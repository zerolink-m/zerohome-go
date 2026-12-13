import { createServer, request } from 'node:http'
import { readFile } from 'node:fs/promises'
import { extname, resolve, sep } from 'node:path'
import { randomBytes } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { createRequire } from 'node:module'

const [dist, marker, playwright, executablePath] = process.argv.slice(2)
const loopback = '127.0.0.1'
const go = `http://${loopback}:8000`
const profilePath = '/v1/users/me'
const email = `browser-${randomBytes(8).toString('hex')}@example.test`
const password = `Fixture-${randomBytes(18).toString('hex')}!`
const storageKey = 'zc_bearer_session'

class CheckFailure extends Error {}

function check(condition, message) {
  if (!condition) throw new CheckFailure(message)
}

async function api(path, init, status, code) {
  const res = await fetch(`${go}${path}`, { ...init, redirect: 'error', signal: AbortSignal.timeout(5000) })
  check(res.status === status, `Unexpected Go HTTP status: ${res.status} (expected ${status})`)
  const body = await res.json()
  check(body.code === code, `Go API envelope did not return ${code}`)
  return body.data
}

async function seed() {
  for (let n = 0; ; n++) {
    try {
      check((await api('/v1/health', {}, 200, '000')).status === 'ok', 'Go is not healthy')
      break
    } catch (error) {
      if (n === 29 || error.cause?.code !== 'ECONNREFUSED') throw error
      await delay(1000)
    }
  }
  const version = await api('/v1/version', {}, 200, '000')
  check(version.version.app === marker, 'Wrong Go instance; refusing to seed')
  const data = await api('/v1/auth/register', {
    method: 'POST', headers: { 'Content-Type': 'application/json', 'User-Agent': 'Browser fixture registration' },
    body: JSON.stringify({ data: { user: { email, password, name: 'Browser', surname: 'Fixture' } } }),
  }, 201, '039')
  check(Number.isSafeInteger(data.user?.id) && data.user.id > 0 && data.token, 'Go did not create a fixture user and session')
  return data
}

const types = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml', '.png': 'image/png',
  '.ico': 'image/x-icon', '.woff': 'font/woff', '.woff2': 'font/woff2', '.webmanifest': 'application/manifest+json',
}
const spa = new Set(['/', '/login', '/account'])

// Forward browser requests unchanged in meaning to the actual Go API; no mocks,
// redirect following, alternate upstream, or SPA fallback for API errors.
function proxy(req, res, path) {
  const headers = Object.fromEntries(['accept', 'authorization', 'content-type', 'content-length', 'user-agent', 'x-pwa']
    .filter(key => req.headers[key] !== undefined).map(key => [key, req.headers[key]]))
  const upstream = request(go, { path, method: req.method, headers, signal: AbortSignal.timeout(15000) }, got => {
    if (got.statusCode >= 300 && got.statusCode < 400) {
      got.resume()
      res.writeHead(502).end()
      return
    }
    res.writeHead(got.statusCode, {
      'Content-Type': got.headers['content-type'] ?? 'application/octet-stream', 'Cache-Control': 'no-store',
    })
    got.on('error', () => res.destroy())
    got.pipe(res)
  })
  upstream.on('error', () => res.headersSent ? res.destroy() : res.writeHead(502).end())
  res.on('close', () => upstream.destroy())
  req.pipe(upstream)
}

function frontend(allowApi) {
  const server = createServer(async (req, res) => {
    try {
      if (req.headers.host !== `${loopback}:${server.address().port}` || !req.url?.startsWith('/') || req.url.startsWith('//')) {
        return res.writeHead(400).end()
      }
      const url = new URL(req.url, `http://${req.headers.host}`)
      if (url.pathname === '/v1' || url.pathname.startsWith('/v1/')) {
        if (!allowApi(req.method, url.pathname)) return res.writeHead(403).end()
        return proxy(req, res, url.pathname + url.search)
      }
      if (req.method !== 'GET') return res.writeHead(405).end()
      const file = resolve(dist, `.${spa.has(url.pathname) ? '/index.html' : decodeURIComponent(url.pathname)}`)
      if (!file.startsWith(`${dist}${sep}`)) return res.writeHead(403).end()
      const type = types[extname(file)]
      if (!type) return res.writeHead(404).end()
      const bytes = await readFile(file)
      res.writeHead(200, { 'Content-Type': type, 'X-Content-Type-Options': 'nosniff', 'Cache-Control': 'no-store' }).end(bytes)
    } catch {
      res.writeHead(404).end()
    }
  })
  server.on('upgrade', (_req, socket) => socket.destroy())
  server.on('connect', (_req, socket) => socket.destroy())
  return server
}

let stage = 'verify Go and register synthetic fixture'
let server, browser, context
try {
  const registration = await seed()
  const uid = registration.user.id
  const sessionsPath = `/v1/users/${uid}/sessions`
  const allowApi = (method, path) =>
    (method === 'GET' && ['/v1/health', '/v1/config', '/v1/version', '/v1/config/time', profilePath, sessionsPath].includes(path)) ||
    (method === 'POST' && ['/v1/auth/login', '/v1/auth/logout'].includes(path))

  stage = 'start loopback gateway and local Chromium'
  server = frontend(allowApi)
  await new Promise((ok, fail) => server.once('error', fail).listen(0, loopback, ok))
  const origin = `http://${loopback}:${server.address().port}`
  const { chromium } = createRequire(import.meta.url)(playwright)
  browser = await chromium.launch({ executablePath, timeout: 30000, args: [
    '--disable-background-networking', '--disable-quic', '--no-proxy-server',
    '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1',
    '--force-webrtc-ip-handling-policy=disable_non_proxied_udp',
  ] })
  stage = 'create isolated Chromium context and install request interception'
  context = await browser.newContext({ serviceWorkers: 'block' })
  context.setDefaultTimeout(10000)
  context.setDefaultNavigationTimeout(10000)
  const sentinel = 'https://browser-egress-check.invalid/blocked'
  let probes = 0
  let disallowed = 0
  await context.route('**/*', route => {
    const req = route.request()
    const url = new URL(req.url())
    const isApi = url.pathname === '/v1' || url.pathname.startsWith('/v1/')
    if (url.origin === origin && (isApi ? allowApi(req.method(), url.pathname) : req.method() === 'GET')) {
      return route.continue()
    }
    if (req.url() === sentinel) probes++
    else disallowed++
    return route.abort('blockedbyclient')
  })
  await context.routeWebSocket('**/*', route => {
    disallowed++
    return route.close()
  })
  // Skip first-run onboarding only. Do not seed browser auth or API results.
  await context.addInitScript(({ origin, uid }) => {
    if (location.origin === origin) localStorage.setItem(`zc-setup-complete:${uid}`, '1')
  }, { origin, uid })
  const page = await context.newPage()
  const form = page.getByRole('button', { name: 'Войти', exact: true })
  const profile = page.getByText(email, { exact: true })
  const observe = (path, method) => page.waitForResponse(res => {
    const url = new URL(res.url())
    return url.origin === origin && url.pathname === path && res.request().method() === method
  })
  async function responseData(res, status, code) {
    check(res.status() === status, 'Unexpected browser API HTTP status')
    const body = await res.json()
    check(body.code === code, 'Unexpected browser API code')
    return body.data
  }
  async function sameBearer(res, token) {
    check(await res.request().headerValue('authorization') === `Bearer ${token}`, 'Browser did not send the login bearer')
  }

  stage = 'verify anonymous protected-route redirect and external interception'
  await page.goto(`${origin}/account`)
  await page.waitForURL(`${origin}/login`)
  await form.waitFor()
  const blocked = await page.evaluate(async url => {
    try { await fetch(url); return false } catch { return true }
  }, sentinel)
  check(blocked && probes === 1, 'External probe did not hit browser interception')
  await api(sessionsPath, {}, 401, '177')
  console.log('PASS: protected route redirects, Go denies anonymous session read, and browser interception blocks external probe')

  stage = 'submit login and validate protected profile'
  await page.getByLabel('Email', { exact: true }).fill(email)
  await page.getByLabel('Пароль', { exact: true }).fill(password)
  const [loggedIn, me] = await Promise.all([
    observe('/v1/auth/login', 'POST'), observe(profilePath, 'GET'), form.click(),
  ])
  const { token } = await responseData(loggedIn, 200, '014')
  check(typeof token === 'string' && token && token !== registration.token, 'Login did not issue a distinct bearer')
  await sameBearer(me, token)
  const { user } = await responseData(me, 200, '000')
  check(user.id === uid && user.email === email, 'Go returned the wrong fixture profile')
  await page.waitForURL(`${origin}/account`)
  await profile.waitFor()
  console.log('PASS: React form logs in against Go and displays the protected fixture profile')

  stage = 'reload and read sessions from account UI'
  const [restored] = await Promise.all([observe(profilePath, 'GET'), page.reload()])
  await sameBearer(restored, token)
  check((await responseData(restored, 200, '000')).user.id === uid, 'Reload did not restore fixture identity')
  await profile.waitFor()
  const [listed] = await Promise.all([
    observe(sessionsPath, 'GET'), page.getByRole('button', { name: 'Мои сессии', exact: true }).click(),
  ])
  await sameBearer(listed, token)
  const { sessions } = await responseData(listed, 200, '000')
  const ua = await listed.request().headerValue('user-agent')
  const browserSession = sessions.find(s => s.ua === ua)
  check(sessions.length === 2 && Number.isSafeInteger(browserSession?.id), 'Expected two sessions including browser login')
  await page.getByText(ua, { exact: true }).waitFor()
  console.log('PASS: reload restores bearer and account UI renders the Go-backed browser session')

  stage = 'confirm UI logout and validate Go revocation'
  await page.getByRole('button', { name: 'Выйти', exact: true }).click()
  const dialog = page.getByRole('dialog', { name: 'Выйти из аккаунта?' })
  const [loggedOut] = await Promise.all([
    observe('/v1/auth/logout', 'POST'), dialog.getByRole('button', { name: 'Выйти', exact: true }).click(),
  ])
  await sameBearer(loggedOut, token)
  check((await responseData(loggedOut, 200, '034')).session.id === browserSession.id, 'Go logout did not identify the browser session')
  await page.waitForURL(`${origin}/login`)
  await form.waitFor()
  check(await page.evaluate(key => localStorage.getItem(key) === null, storageKey), 'Logout did not clear browser bearer storage')
  await page.goto(`${origin}/account`)
  await page.waitForURL(`${origin}/login`)
  await form.waitFor()
  await api(sessionsPath, { headers: { Authorization: `Bearer ${token}`, 'User-Agent': ua } }, 401, '167')
  const remaining = await api(sessionsPath, { headers: {
    Authorization: `Bearer ${registration.token}`, 'User-Agent': 'Browser fixture registration',
  } }, 200, '000')
  check(remaining.sessions.length === 1, 'Logout did not leave exactly the independent registration session')
  check(disallowed === 0, 'Browser attempted requests outside the permitted session slice')
  console.log('PASS: UI logout clears local session, protects the route again, and revokes only the browser bearer in Go')
} catch (error) {
  // Playwright diagnostics may contain filled values or requests. Log the stage only.
  const reason = error instanceof CheckFailure ? error.message : `${error.name}; request details withheld`
  console.error(`FAIL: ${stage}: ${reason}`)
  process.exitCode = 1
} finally {
  await context?.close()
  await browser?.close()
  server?.closeAllConnections()
  server?.close()
}
