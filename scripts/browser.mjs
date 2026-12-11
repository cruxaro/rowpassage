import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {mkdir,readFile} from "node:fs/promises";
import path from "node:path";
import readline from "node:readline";
import {chromium} from "playwright";

const fixture=spawn("uv",["run","--locked","--no-sync","python","-m","scripts.browser_fixture"],{stdio:["ignore","pipe","inherit"]});
const output=process.env.ROWPASSAGE_BROWSER_OUTPUT??"artifacts/browser";
let browser;
try{
  const [line]=await Promise.race([
    once(readline.createInterface({input:fixture.stdout}),"line"),
    once(fixture,"exit").then(()=>{throw Error("Migration fixture exited");}),
    new Promise((_,reject)=>setTimeout(()=>reject(Error("Migration fixture startup timeout")),30000).unref()),
  ]);
  const {url}=JSON.parse(line);
  await mkdir(output,{recursive:true});
  browser=await chromium.launch(process.env.ROWPASSAGE_CHROME?{executablePath:process.env.ROWPASSAGE_CHROME}:{});
  const desktop=await browser.newContext({baseURL:url,viewport:{width:1440,height:960}});
  const page=await desktop.newPage();
  await page.goto("/");
  await page.keyboard.press("Tab");
  assert.equal(await page.evaluate(()=>document.activeElement.textContent.trim()),"Skip to content");
  await page.getByText("contracts",{exact:true}).click();
  await page.getByText("parse_decimal",{exact:true}).waitFor();
  await page.screenshot({path:path.join(output,"plan-desktop.png"),fullPage:true});
  await page.getByRole("link",{name:"Dry run report"}).click();
  await page.getByRole("heading",{name:"Row reconciliation"}).waitFor();
  const raw=await page.request.get("/report/dry-run?format=json");
  assert.equal((await raw.json()).equal,true);
  const mobile=await browser.newContext({baseURL:url,bypassCSP:true,viewport:{width:390,height:844}});
  const screen=await mobile.newPage();
  const axe=await readFile(new URL("../node_modules/axe-core/axe.min.js",import.meta.url),"utf8");
  for(const route of ["/","/report/apply"]){
    await screen.goto(route);
    await screen.addScriptTag({content:axe});
    const result=await screen.evaluate(async()=>window.axe.run({
      runOnly:{type:"tag",values:["wcag2a","wcag2aa","wcag21a","wcag21aa"]},
    }));
    assert.deepEqual(result.violations.map(item=>item.id),[]);
    assert.equal(await screen.evaluate(()=>document.documentElement.scrollWidth),390);
  }
  await screen.screenshot({path:path.join(output,"reconciliation-mobile.png"),fullPage:true});
  console.log("Browser migration evidence workflow passed. Two axe checks passed.");
}finally{
  if(browser) await browser.close();
  fixture.kill("SIGTERM");
  if(fixture.exitCode===null && fixture.signalCode===null) await once(fixture,"exit");
}
