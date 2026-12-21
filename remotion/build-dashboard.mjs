import {build} from "esbuild";
import {readFile,writeFile} from "node:fs/promises";
import {resolve} from "node:path";

const output=await build({
  entryPoints:["src/dashboard.tsx"],
  bundle:true,
  write:false,
  minify:true,
  legalComments:"inline",
  platform:"browser",
  charset:"utf8",
  target:"es2022",
  define:{"process.env.NODE_ENV":"\"production\""}
});
const css=await readFile("dashboard.css","utf8");
const script=output.outputFiles[0].text.replace(/<\/script/gi,"<\\/script");
const html="<!doctype html><html lang=\"ko\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>메시지 전달 방식과 속도 비교</title><style>"+css+"</style></head><body><div id=\"root\"></div><script>"+script+"</script></body></html>\n";
await writeFile(resolve(process.argv[2] ?? "message-queues-remotion.html"),html.replace(/[ \t]+$/gm,""));
