/** Exercise the built SDK against a local gateway and source only. */
import process from "node:process";
import console from "node:console";
import { OpenWatch } from "openwatch";

const [baseUrl, source] = process.argv.slice(2);
for (const input of [baseUrl, source]) {
  const url = new URL(input);
  if (!["127.0.0.1", "localhost", "[::1]"].includes(url.hostname))
    throw new Error("watch-loopback requires loopback URLs");
}
const client = new OpenWatch({ baseUrl, apiKey: "test" });
const questions = [{ id: "door", text: "door open?", type: "yes_no" }];
let count = 0;
for await (const { seq, t } of client.watch(source, { questions, model: "span-03" })) {
  count++;
  console.log(JSON.stringify({ seq, t }));
}
console.log(JSON.stringify({ count }));
