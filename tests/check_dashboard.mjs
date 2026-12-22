import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import assert from "node:assert/strict";

const [host, root] = process.argv.slice(2);
const browser = spawn(process.env.CHROME ?? "google-chrome", [
  "--headless", "--no-first-run", "--no-default-browser-check", "--disable-background-networking",
  "--disable-gpu", "--disable-extensions", "--remote-debugging-pipe", "--user-data-dir=" + root + "/chrome"
], {stdio:["ignore", "ignore", "ignore", "pipe", "pipe"]});
const pending = new Map();
let partial = "", sequence = 0;
browser.stdio[4].setEncoding("utf8").on("data", (chunk) => {
  const rows = (partial+chunk).split("\0");
  partial = rows.pop();
  for (const line of rows) {
    const reply = JSON.parse(line);
    if (pending.has(reply.id)) {
      pending.get(reply.id)(reply);
      pending.delete(reply.id);
    }
  }
});
async function command(method,params={},sessionId) {
  const id = ++sequence;
  const response = new Promise((resolve) => pending.set(id,resolve));
  browser.stdio[3].write(JSON.stringify({method,id,params,sessionId})+"\0");
  const result = await response;
  assert(!result.error, JSON.stringify(result.error));
  return result.result;
}
try {
  const {targetId} = await command("Target.createTarget",{url:"about:blank"});
  const {sessionId} = await command("Target.attachToTarget",{targetId,flatten:true});
  async function evaluate(expression) {
    const answer = await command("Runtime.evaluate",{expression,returnByValue:true,awaitPromise:true},sessionId);
    assert(!answer.exceptionDetails,JSON.stringify(answer.exceptionDetails));
    return answer.result.value;
  }
  async function until(condition) {
    for (let i=0;i<80;i++) {
      if (await evaluate(condition)) return;
      await delay(100);
    }
    throw new Error(condition+" in "+await evaluate("document.body.innerText.slice(0,500)"));
  }
  for (const source_profile of ["official_test","official_train","custom"]) {
    writeFileSync(root+"/producer.json",JSON.stringify({source_profile, sent:60, received:60, state:"sent",csv:"fixture.csv"}));
    await command("Page.navigate",{url:"http://"+host+"/live?case="+source_profile+"#dieu-hanh"},sessionId);
    await delay(350);
    await until("document.querySelector('#executive-table tbody') && document.querySelector('#business-month').options.length");
    const test = source_profile==="official_test";
    assert.equal(await evaluate("!document.querySelector('#executive-reference').hidden"),test);
    assert.equal(await evaluate("document.querySelector('#business-month').options.length > 1"),test);
    await evaluate("location.hash='#so-sanh'");
    await until("document.querySelector('#comparison-table tbody')");
    assert.equal(await evaluate("document.querySelector('#comparison-table').innerText.includes('7/2018')"),test);
    await evaluate("location.hash=document.querySelector('[data-business-view=audit]').hash");
    await until("document.querySelector('#audit-groups tbody')");
    await evaluate("location.hash='#tra-cuu'");
    await until("document.querySelectorAll('#explorer-rows tr').length===50");
    const url = await evaluate("document.querySelector('#export-ledger').href");
    const csv = await (await fetch(url)).text();
    assert.equal(csv.trim().split("\n").length,61);
    const threshold = await fetch("http://"+host+"/api/live/threshold",{method:"POST",
      headers:{"Content-Type":"application/json","X-P3-Dashboard":"live"},body:'{"threshold":0.3}'});
    assert.equal(threshold.status,409);
    console.log(source_profile,"passed");
  }
} finally {
  await command("Browser.close");
}
