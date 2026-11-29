import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createServer } from 'node:http'
import { existsSync, lstatSync, readFileSync, realpathSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'

assert.equal(process.platform, 'win32')
const [pkg, dir] = process.argv.slice(2)
const exe = join(pkg, 'AUTO-MAS.exe')
const version = JSON.parse(readFileSync(join(pkg, 'resources', 'worktree-profile-isolation.json')))
assert.equal(version.worktreeProfileIsolation, 1)
const endpoint = 'http://127.0.0.1:36164/'
const marker = 'automas_pr2211_synthetic_session'
const fake = createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*')
  res.setHeader('Content-Type', 'application/json')
  if (req.url === '/health' || req.url === '/healthz') res.end('{"status":"ok"}')
  else { res.statusCode = 404; res.end('{"code":404}') }
})
await new Promise((resolve, reject) => fake.once('error', reject).listen(36164, '127.0.0.1', resolve))

async function waitFor(fn, limit, label) {
  const deadline = Date.now() + limit
  while (Date.now() < deadline) {
    const result = await fn()
    if (result) return result
    await delay(350)
  }
  throw new Error(label)
}

async function connect(url) {
  assert.equal(new URL(url).hostname, '127.0.0.1')
  const ws = new WebSocket(url)
  await once(ws, 'open')
  const pending = new Map()
  ws.addEventListener('message', event => {
    const reply = JSON.parse(event.data)
    const req = pending.get(reply.id)
    if (req) {
      pending.delete(reply.id)
      if (reply.error) req.reject(new Error(reply.error.message))
      else req.resolve(reply.result)
    }
  })
  let id = 0
  return {
    close: () => ws.close(),
    async call(method, params = {}, timeoutMs = 8000) {
      const current = ++id
      const timeout = setTimeout(() => {
        pending.get(current)?.reject(new Error(`CDP timeout: ${method}`))
        pending.delete(current)
      }, timeoutMs)
      try {
        return await new Promise((resolve, reject) => {
          pending.set(current, { resolve, reject })
          ws.send(JSON.stringify({ id: current, method, params }))
        })
      } finally {
        clearTimeout(timeout)
      }
    },
  }
}

async function run(tree, port, expected, write) {
  const repo = join(dir, tree)
  const home = join(repo, '.automas-dev-electron')
  const env = {
    ...process.env,
    AUTO_MAS_BACKEND_REPO: repo,
    AUTO_MAS_DEVELOPER_HOME: home,
    AUTO_MAS_BACKEND_RUNTIME_ROOT: pkg,
    AUTO_MAS_ENV: 'development',
    AUTO_MAS_HTTP_PORT: '36164',
    AUTO_MAS_TELEMETRY: 'disabled',
  }
  const child = spawn(exe, [
    '--connect-existing-backend',
    '--disable-gpu',
    '--remote-debugging-address=127.0.0.1',
    `--remote-debugging-port=${port}`,
  ], { cwd: repo, env, windowsHide: true, stdio: ['ignore', 'ignore', 'pipe'] })
  let spawnError
  let diagnostic = ''
  child.stderr.on('data', chunk => {
    diagnostic = (diagnostic + chunk.toString()).slice(-3000)
  })
  child.on('error', error => { spawnError = error })
  let cdp, browserCdp
  try {
    const target = await waitFor(async () => {
      if (spawnError) throw spawnError
      if (child.exitCode !== null) throw new Error(`Electron exited early: ${child.exitCode}`)
      try {
        const res = await fetch(`http://127.0.0.1:${port}/json/list`, { signal: AbortSignal.timeout(1000) })
        return (await res.json()).find(x => x.type === 'page' && x.url.startsWith('file:') && x.webSocketDebuggerUrl)
      } catch { return null }
    }, 45000, 'No packaged renderer debugging target')
    cdp = await connect(target.webSocketDebuggerUrl)
    console.log(`${tree}: packaged page attached`)
    const cookies = async () => (await cdp.call('Network.getCookies', { urls: [endpoint] })).cookies
    const values = (await cookies()).filter(c => c.name === marker).map(c => c.value)
    assert.deepEqual(values, expected ? [expected] : [])
    if (write) {
      const result = await cdp.call('Network.setCookie', {
        name: marker, value: write, url: endpoint, expires: Date.now() / 1000 + 3600,
      })
      assert.equal(result.success, true)
      assert.deepEqual((await cookies()).filter(c => c.name === marker).map(c => c.value), [write])
    }
    assert.equal(existsSync(join(repo, '.venv')), false)
    assert.equal(lstatSync(home).isSymbolicLink(), false)
    const profiles = readdirSync(home).filter(name => name.endsWith('-dev'))
    assert.equal(profiles.length, 1)
    const profile = realpathSync(join(home, profiles[0]))
    assert.equal(profile.toLowerCase(), join(realpathSync(home), profiles[0]).toLowerCase())
    console.log(`${tree}: isolated cookie state verified; requesting normal quit`)
    const requested = new AbortController()
    const versionUrl = `http://127.0.0.1:${port}/json/version`
    const metadata = await (await fetch(versionUrl, { signal: AbortSignal.timeout(3000) })).json()
    browserCdp = await connect(metadata.webSocketDebuggerUrl)
    const close = browserCdp.call('Browser.close', {}, 18000)
    try {
      await Promise.race([close, once(child, 'exit', { signal: requested.signal })])
    } finally {
      requested.abort()
    }
    await waitFor(() => child.exitCode !== null, 35000, 'Application did not quit cleanly')
    assert.equal(child.exitCode, 0)
    assert.equal(existsSync(join(profile, 'Network', 'Cookies')), true)
    console.log(`${tree}: process exited cleanly with cookie database in its own profile`)
    return profile
  } catch (error) {
    console.error(diagnostic.split(/\r?\n/).filter(line => /GPU process|FATAL|ERROR:|DevTools listening/.test(line)).slice(-12).join('\n'))
    throw error
  } finally {
    cdp?.close()
    browserCdp?.close()
    if (child.exitCode === null && child.pid) child.kill()
  }
}

try {
  const a = await run('tree A', 39411, undefined, 'only-worktree-a')
  const b = await run('tree B', 39412, undefined, 'only-worktree-b')
  const again = await run('tree A', 39413, 'only-worktree-a', undefined)
  assert.equal(a, again)
  assert.notEqual(a.toLowerCase(), b.toLowerCase())
  console.log('PASS: packaged Windows Electron A -> B -> A isolates and persists synthetic Chromium cookies')
  console.log('Scope: connects to a loopback stub; does not assert the owned Runtime/Start lifecycle')
} finally {
  fake.close()
}
