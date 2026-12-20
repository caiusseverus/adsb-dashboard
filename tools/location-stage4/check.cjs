// Optional offline smoke test for the generated comparison report.
const { chromium } = require('playwright')
const assert = require('node:assert/strict')
const { pathToFileURL } = require('node:url')

;(async () => {
  const browser = await chromium.launch()
  try {
    const page = await browser.newPage({ offline: true })
    page.on('pageerror', error => { throw error })
    await page.goto(pathToFileURL(process.argv[2]).href)
    let populated = 0
    for (const mode of ['operational', 'native_post20', 'full_history']) {
      await page.selectOption('#mode', mode)
      let count
      for (const period of ['quiet', 'busy']) {
        await page.selectOption('#period', period)
        const rows = page.locator('tbody tr')
        count ??= await rows.count()
        assert.equal(await rows.count(), count)
        if (!count) continue
        populated++
        await page.locator('th').last().click()
        const cells = rows.first().locator('td')
        assert.equal(await cells.count(), mode === 'full_history' ? 11 : 13)
        const id = await cells.nth(2).innerText()
        await page.fill('#find', 'track ' + id)
        assert.ok((await rows.locator('td:nth-child(3)').allTextContents()).includes(id))
        await page.fill('#find', '')
      }
    }
    assert.ok(populated, 'No matched tracks in any view')
    console.log('Report checks passed for', populated, 'populated views')
  } finally {
    await browser.close()
  }
})()
