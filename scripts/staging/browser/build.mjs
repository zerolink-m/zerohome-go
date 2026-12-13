// Run from the scratch copy, with an empty environment and no network.
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { spawnSync } from 'node:child_process'

const lock = JSON.parse(readFileSync('package-lock.json', 'utf8'))
if (lock.lockfileVersion !== 3 || !lock.packages?.['node_modules/vite']) {
  throw new Error('Expected npm lockfile v3 with Vite')
}
for (const [path, pkg] of Object.entries(lock.packages)) {
  if (!path) continue
  if (!/^node_modules\//.test(path) || path.split('/').includes('..')) {
    throw new Error('Unexpected lockfile dependency path')
  }
  let installed
  try {
    installed = JSON.parse(readFileSync(`${path}/package.json`, 'utf8'))
  } catch (error) {
    if (error.code === 'ENOENT' && pkg.optional) continue // native packages for other platforms
    throw error
  }
  if (installed.version !== pkg.version) throw new Error(`Installed dependency does not match lock: ${path}`)
}
const result = spawnSync(process.execPath, [resolve('node_modules/vite/bin/vite.js'), 'build'], {
  stdio: 'inherit',
  env: {
    ...process.env,
    SERVERS: JSON.stringify({
      strategy: 'round-robin', failover: { enabled: false }, servers: [{ address: '/v1', supported: ['http'] }],
    }),
  },
})
if (result.status !== 0) process.exit(1)
