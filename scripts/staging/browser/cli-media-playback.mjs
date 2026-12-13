// Chromium check of the pinned, freshly built application. Only compiled static
// files are served via Playwright: API requests go unchanged to the real CLI.
import { readFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { join } from 'node:path'

const UA = 'zerohome-cli-media/1' // Existing owner session is bound to this UA.
const TYPES = { html: 'text/html', js: 'text/javascript', css: 'text/css', svg: 'image/svg+xml',
  png: 'image/png', ico: 'image/x-icon', webp: 'image/webp', woff2: 'font/woff2', woff: 'font/woff',
  json: 'application/json' }
const CONFIG = '/v1/config/frontend/supported_streams'
const FORMAT_ERROR = 'Не удалось загрузить список форматов. Повторяем попытку…'

async function check(browser, port, { camera, uid, owner }) {
  const origin = `http://127.0.0.1:${port}`
  const live = `/cams/${camera}/live`
  const cam = `/v1/cams/${camera}`
  const evidence = { chromium: browser.version(), camera_http: null, config_http: null, config_unported: false,
    stream_requests: 0, stream_http: null, stream_bearer_only: false, stream_video_mp4: false,
    selector_error: false, frames: 0, changing_pixels: false, media_error: null,
    mse_audio_track_missing: false, mse_decode_error: false }
  const context = await browser.newContext({ userAgent: UA, serviceWorkers: 'block', viewport: { width: 1100, height: 800 },
    storageState: { cookies: [], origins: [{ origin, localStorage: [
      { name: 'zc_bearer_session', value: JSON.stringify({ token: owner, uid, role: 'user' }) },
      { name: `zc-setup-complete:${uid}`, value: '1' },
      { name: 'zc-preferred-stream-format', value: 'fmp4' },
    ] }] } })
  try {
    await context.route('**/*', async route => {
      const url = new URL(route.request().url())
      if (url.origin !== origin) return route.abort()
      if (url.pathname.startsWith('/v1/')) return route.continue()
      if (route.request().method() !== 'GET') return route.abort()
      const file = url.pathname === live && route.request().isNavigationRequest() ? 'index.html'
        : /^\/(?:[A-Za-z0-9_-]+\/)*[A-Za-z0-9_.-]+\.[A-Za-z0-9]+$/.test(url.pathname)
          ? url.pathname.slice(1) : null
      const contentType = file && TYPES[file.split('.').at(-1)]
      if (!contentType) return route.abort()
      let body
      try { body = await readFile(join('/dist', file)) } catch { return route.abort() }
      return route.fulfill({ contentType, body })
    })
    const page = await context.newPage()
    const media = await context.newCDPSession(page)
    media.on('Media.playerMessagesLogged', ({ messages }) => {
      for (const { message } of messages) {
        if (/initialization segment misses expected.*(aac|mp4a|audio)|audio codec.*specified.*no audio track/i.test(message)) {
          evidence.mse_audio_track_missing = true
        }
      }
    })
    media.on('Media.playerErrorsRaised', ({ errors }) => {
      if (errors.some(error => error.errorType === 'PipelineStatus' && error.code === 3)) evidence.mse_decode_error = true
    })
    await media.send('Media.enable')
    page.on('request', request => {
      if (new URL(request.url()).pathname === `${cam}/stream`) evidence.stream_requests++
    })
    let streamReply
    page.on('response', response => {
      const url = new URL(response.url())
      if (url.origin !== origin || url.pathname !== `${cam}/stream`) return
      if (!streamReply || streamReply.status() !== 200) streamReply = response
    })
    const onResponse = path => page.waitForResponse(response => response.url() === origin + path &&
      response.request().method() === 'GET', { timeout: 8500 }).catch(() => null)
    const cameraResponse = onResponse(cam)
    const formatResponse = onResponse(CONFIG)
    await page.goto(origin + live, { waitUntil: 'domcontentloaded', timeout: 7000 })
    const cameraReply = await cameraResponse
    const formatReply = await formatResponse
    evidence.camera_http = cameraReply?.status() ?? null
    evidence.config_http = formatReply?.status() ?? null
    const heading = page.getByRole('heading', { name: 'Synthetic', exact: true })
    if (evidence.camera_http === 200) await heading.waitFor({ timeout: 2500 }).catch(() => {})
    if (evidence.camera_http !== 200 || !await heading.isVisible()) {
      return { result: 'FAIL', reason: 'camera-page', ...evidence }
    }
    if (evidence.config_http === 404) {
      evidence.config_unported = (await formatReply.json().catch(() => null))?.code === '217'
      await page.getByRole('alert').filter({ hasText: FORMAT_ERROR }).waitFor({ timeout: 3000 }).catch(() => {})
      evidence.selector_error = await page.getByRole('alert').filter({ hasText: FORMAT_ERROR }).isVisible()
      if (evidence.config_unported && evidence.selector_error && evidence.stream_requests === 0 &&
          await page.locator('video, canvas').count() === 0) {
        return { result: 'BLOCKED', reason: 'supported-streams-unported', ...evidence }
      }
    }
    if (evidence.config_http !== 200) return { result: 'FAIL', reason: 'format-config', ...evidence }
    // Observe the actual visible player. Frame callbacks establish presentation;
    // sampling the decoded pixels rules out a static/blank placeholder.
    const frames = await page.evaluate(() => new Promise(resolve => {
      const surface = document.createElement('canvas')
      surface.width = 32
      surface.height = 18
      const ctx = surface.getContext('2d', { willReadFrequently: true })
      const samples = new Set()
      let frames = 0
      let lastTime = -1
      let nextFrame = null
      let target = null
      let done = false
      function finish() {
        if (done) return
        done = true
        clearTimeout(deadline)
        if (nextFrame !== null) target?.cancelVideoFrameCallback(nextFrame)
        const video = document.querySelector('video')
        resolve({ frames, changing_pixels: samples.size >= 2, media_error: video?.error?.code ?? null })
      }
      const deadline = setTimeout(finish, 12500)
      function poll() {
        if (done) return
        const video = document.querySelector('video')
        if (!video?.requestVideoFrameCallback) { requestAnimationFrame(poll); return }
        target = video
        nextFrame = video.requestVideoFrameCallback((_, frame) => {
          nextFrame = null
          const rect = video.getBoundingClientRect()
          if (video.isConnected && !video.paused && video.videoWidth === 160 && video.videoHeight === 90 &&
              frame.width === 160 && frame.height === 90 && rect.width > 0 && rect.height > 0 &&
              getComputedStyle(video).visibility === 'visible' && frame.mediaTime > lastTime) {
            ctx.drawImage(video, 0, 0, surface.width, surface.height)
            const rgba = ctx.getImageData(0, 0, surface.width, surface.height).data
            const rgb = new Set()
            let hash = 2166136261
            for (let i = 0; i < rgba.length; i += 4) {
              const pixel = (rgba[i] << 16) | (rgba[i + 1] << 8) | rgba[i + 2]
              rgb.add(pixel)
              hash = Math.imul(hash ^ pixel, 16777619)
            }
            if (rgb.size > 8) samples.add(hash)
            frames++
            lastTime = frame.mediaTime
          }
          if (frames >= 5 && samples.size >= 2) finish()
          else poll()
        })
      }
      poll()
    }))
    Object.assign(evidence, frames)
    if (streamReply) {
      evidence.stream_http = streamReply.status()
      evidence.stream_video_mp4 = streamReply.headers()['content-type']?.split(';')[0] === 'video/mp4'
      evidence.stream_bearer_only = !new URL(streamReply.url()).search &&
        await streamReply.request().headerValue('authorization') === `Bearer ${owner}`
    }
    if (evidence.stream_http !== 200 || !evidence.stream_bearer_only || !evidence.stream_video_mp4) {
      return { result: 'FAIL', reason: 'fmp4-response', ...evidence }
    }
    if (evidence.frames < 5 || !evidence.changing_pixels) {
      if (evidence.mse_audio_track_missing && evidence.frames === 0) {
        return { result: 'BLOCKED', reason: 'mse-audio-track-missing', ...evidence }
      }
      return { result: 'FAIL', reason: 'fmp4-render', ...evidence }
    }
    return { result: 'PASS', reason: 'fmp4-rendered', ...evidence }
  } finally {
    await context.close()
  }
}

let stage = 'browser-input'
try {
  const port = Number(process.argv[2])
  let input = ''
  for await (const chunk of process.stdin) {
    input += chunk
    if (input.length > 4096) throw new Error('oversize fixture state')
  }
  const state = JSON.parse(input)
  stage = 'playwright-import'
  const { chromium } = createRequire(import.meta.url)('/playwright')
  stage = 'chromium-launch'
  const browser = await chromium.launch({ executablePath: '/chromium/chrome', headless: true, timeout: 8000,
    args: ['--disable-background-networking', '--disable-gpu', '--disable-dev-shm-usage'] })
  try {
    stage = 'browser-execution'
    const result = await check(browser, port, state)
    process.stdout.write(JSON.stringify(result) + '\n')
  } finally {
    await browser.close()
  }
} catch {
  // Don't stringify Playwright errors: they can include request/fixture details.
  process.stdout.write(JSON.stringify({ result: 'FAIL', reason: stage }) + '\n')
}
