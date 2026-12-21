import {build} from "esbuild";
import {readFile,writeFile} from "node:fs/promises";
import {resolve} from "node:path";

const result=await build({
  entryPoints:["src/lesson.ts"],
  bundle:true,
  write:false,
  minify:true,
  legalComments:"inline",
  platform:"browser",
  charset:"utf8",
  target:"es2022"
});
const escapeScript=text=>text.replace(/<\/script/gi,"<\\/script");
const [template,style,live,bridge]=await Promise.all(
  ["lesson.template.html","lesson.css","live-brokers.html","live-brokers.js"].map(path=>readFile(path,"utf8"))
);
const replacements={
  __STYLE__:style,
  __LIVE__:live,
  __LESSON_JS__:escapeScript(result.outputFiles[0].text),
  __LIVE_JS__:escapeScript(bridge)
};
const [outputPath,mode]=process.argv.slice(2);
let html=template.replace(/__(?:STYLE|LIVE|LESSON_JS|LIVE_JS)__/g,token=>replacements[token]);
if (mode==="offline") html=html.replaceAll("./benchmarks.html","./message-queues-remotion.html");
if (mode==="embed") {
  const lesson=template.match(/<section id="simulation"[\s\S]*?<\/section>/)?.[0];
  if (!lesson) throw new Error("Lesson markup is missing");
  const theme="#mq-learning{--paper:var(--background,#f8faf7);--ink:var(--foreground,#162c30);--muted:var(--muted-foreground,#435c60);--hairline:var(--border,#b6c6c3);--chart:var(--background,#eef4ef);color:var(--ink)} #mq-learning #experiment-title{display:none} #mq-learning .experiment{padding:10px 0}";
  html="<style>"+style+theme+"</style><div id=\"mq-learning\">"+lesson+"</div><script>"+escapeScript(result.outputFiles[0].text)+"</script>";
}
await writeFile(resolve(outputPath??"message-queues-demo.html"),html.replace(/[ \t]+$/gm,""));
