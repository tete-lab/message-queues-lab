import {gsap} from "gsap";

type Mode = "ack" | "dead" | "groups" | "replay" | "schedule";
type Station = "source" | "hub" | "upper" | "lower";
type Message = number;
type State = {
  ready: Message[]; log: Message[]; failed: Message[]; working: Message | null;
  done: number; stock: number; sales: number; replay: number; nextId: number;
};
type Motion = {message: Message; route: readonly Station[]; label?: string};
type Transition = {state: State; moves: Motion[]; during: string; title: string; detail: string};
type Position = {x: number; y: number};
const scenes = {
  ack: {method:"RabbitMQ · ACK", place:"작업 대기열", upper:"알림 담당 A", lower:"알림 담당 B",
    intro:"1건을 보내 대기열에 놓아 보세요. 한 단계씩 눌러 담당자가 가져간 요청과 완료 신호를 확인할 수 있습니다.",
    term:"ACK는 담당자가 작업을 마쳤다고 브로커에 보내는 신호입니다. 받은 요청도 ACK 전까지는 처리 중으로 남습니다.",
    code:"rabbit.send(EXCHANGE, ROUTING_KEY, message, correlation);\nchannel.basicAck(delivery, false);"},
  dead: {method:"RabbitMQ · NACK / DLQ",place:"작업 대기열",upper:"알림 담당자",lower:"실패 보관함",
    intro:"실패할 요청을 보내 보세요. 담당자가 실패 신호를 보내면 요청이 원래 줄을 떠나 별도 보관함으로 갑니다.",
    term:"이 예제는 NACK를 requeue=false로 보냅니다. DLX 설정이 실패한 요청을 DLQ로 보냅니다.",
    code:"channel.basicNack(delivery, false, false);"},
  groups: {method:"Kafka · 독립 소비자 그룹",place:"주문 기록 장부",upper:"재고팀",lower:"매출팀",
    intro:"주문을 기록하고 재고팀과 매출팀이 어떻게 같은 기록을 따로 읽는지 살펴보세요.",
    term:"그룹별로 다음에 읽을 오프셋을 저장합니다. 한 팀이 읽어도 다른 팀의 위치와 원래 레코드는 유지됩니다.",
    code:"kafka.send(EVENTS, orderId, eventId);\nacknowledgment.acknowledge();"},
  replay: {method:"Kafka · 리플레이",place:"주문 기록 장부",upper:"기존 매출팀",lower:"새 분석 작업",
    intro:"이미 읽은 주문 세 건이 장부에 있습니다. ‘한 단계 처리’로 새 분석이 첫 주문부터 다시 읽는 모습을 보세요.",
    term:"관찰용 컨슈머가 보존 중인 파티션의 앞부분으로 이동합니다. 기존 소비자 그룹의 커밋 위치는 바뀌지 않습니다.",
    code:"reader.assign(partitions);\nreader.seekToBeginning(partitions);\nreader.poll(Duration.ofMillis(300));"},
  schedule: {method:"Spring · @Scheduled",place:"메모리 대기열",upper:"스케줄러",lower:"알림 처리 코드",
    intro:"한 번에 5건을 넣고 실행 차례를 넘겨 보세요. 도식에서는 한 차례에 최대 3건씩 처리합니다.",
    term:"@Scheduled는 실행 시점을 정합니다. 이 실습은 메모리 큐를 사용합니다. 속도 실측은 10ms fixed delay와 최대 256건으로 실행했습니다.",
    code:"@Scheduled(fixedDelay = 10)\nvoid drain() { /* 메모리 작업을 꺼내 직접 처리 */ }"}
} as const;

const ns="http://www.w3.org/2000/svg";
const must=<T extends HTMLElement>(id:string)=>document.getElementById(id) as T;
const map=document.getElementById("message-map") as unknown as SVGSVGElement;
const stationLayer=map.querySelector("#map-stations")!;
const routeLayer=map.querySelector("#routes")!;
const packetLayer=map.querySelector("#map-packets")!;
const modeButtons=[...document.querySelectorAll<HTMLButtonElement>("[data-mode]")];
const narrow=matchMedia("(max-width: 820px)");
const reduced=matchMedia("(prefers-reduced-motion: reduce)");
const buttons={
  one:must<HTMLButtonElement>("send-one"), many:must<HTMLButtonElement>("send-many"),
  next:must<HTMLButtonElement>("step-action"), auto:must<HTMLButtonElement>("auto-action"),
  undo:must<HTMLButtonElement>("undo-action")
};
let mode:Mode="ack";
let state=initialState(mode);
let timeline:gsap.core.Timeline | undefined;
let timer:number | undefined;
let automatic=false;
let busy=false;
let history:State[]=[];
let title="먼저 주문을 한 건 보내세요";
let detail:string=scenes.ack.intro;
let active:readonly Station[]=[];

function initialState(kind:Mode):State{
  const starting=kind==="replay" ? [1,2,3] : [];
  return {ready:[],log:starting,failed:[],working:null,done:0,stock:starting.length,sales:starting.length,replay:0,nextId:starting.length+1};
}
function copy(input:State):State{
  return {...input,ready:[...input.ready],log:[...input.log],failed:[...input.failed]};
}
function count(n:number){return n.toLocaleString("ko-KR")+"건";}
function messageText(id:number){return "#"+String(id).padStart(3,"0");}
function logMode(){return mode==="groups"||mode==="replay";}
function hasRoom(){return (logMode()?state.log.length:state.ready.length)<20;}
function canStep(){
  if(mode==="groups")return Math.min(state.stock,state.sales)<state.log.length;
  if(mode==="replay")return state.replay<state.log.length;
  return state.working!==null||state.ready.length>0;
}

function svg<K extends keyof SVGElementTagNameMap>(name:K,attrs:Record<string,string|number>={}){
  const node=document.createElementNS(ns,name);
  for(const [key,value] of Object.entries(attrs))node.setAttribute(key,String(value));
  return node;
}
function text(label:string,x:number,y:number,className:string,anchor="middle"){
  const node=svg("text",{x,y,class:className,"text-anchor":anchor});
  node.textContent=label;
  return node;
}
const desktop:Record<Station,Position>={source:{x:102,y:165},hub:{x:397,y:165},upper:{x:682,y:103},lower:{x:682,y:238}};
const mobile:Record<Station,Position>={source:{x:216,y:49},hub:{x:216,y:177},upper:{x:105,y:303},lower:{x:323,y:303}};
const stationPositions=()=>narrow.matches?mobile:desktop;
const iconShapes:Record<Station,string>={
  source:"M-11 9 L-11 -5 L11 -5 L11 9 Z M-14 -5 L-10 -12 L10 -12 L14 -5 M-3 9 L-3 1 L3 1 L3 9",
  hub:"M-13 -8 H13 V9 H-13 Z M-13 -1 H-5 L-2 3 H2 L5 -1 H13",
  upper:"M-12 -8 L0 1 L12 -8 M-12 -8 H12 V9 H-12 Z",
  lower:"M-13 -8 H-3 L0 -4 H13 V9 H-13 Z"
};

function track(from:Station,to:Station){
  const p=stationPositions();
  const a=p[from],b=p[to];
  if(narrow.matches){
    const reverse=a.y>b.y;
    const ay=a.y+(reverse?(from==="hub"?-52:-31):(from==="hub"?55:47));
    const by=b.y+(reverse?(to==="hub"?55:47):(to==="hub"?-52:-31));
    if(new Set([from,to]).size===2&&a.y===b.y){
      return "M "+(a.x+36)+" "+(a.y+31)+" C "+a.x+" "+(a.y+84)+", "+b.x+" "+(a.y+84)+", "+(b.x-36)+" "+(b.y+31);
    }
    const mid=(ay+by)/2;
    return "M "+a.x+" "+ay+" C "+a.x+" "+mid+", "+b.x+" "+mid+", "+b.x+" "+by;
  }
  if(a.x===b.x){
    const ay=a.y+29,by=b.y-24;
    return "M "+(a.x+39)+" "+ay+" C "+(a.x+118)+" "+ay+", "+(b.x+118)+" "+by+", "+(b.x+39)+" "+by;
  }
  const dir=b.x>a.x?1:-1;
  const ax=a.x+dir*(from==="hub"?112:52);
  const bx=b.x-dir*(to==="hub"?112:52);
  const mid=(ax+bx)/2;
  return "M "+ax+" "+a.y+" C "+mid+" "+a.y+", "+mid+" "+b.y+", "+bx+" "+b.y;
}

function baseRoutes(): [Station,Station][] {
  const pairs:[Station,Station][]=[["source","hub"],["hub","upper"]];
  if(mode==="ack"||mode==="dead"||mode==="groups"||mode==="replay")pairs.push(["hub","lower"]);
  if(mode==="schedule")pairs.push(["upper","lower"]);
  return pairs;
}
function currentStats(): [string,string][]{
  switch(mode){
    case "ack": return [["대기",count(state.ready.length)],["처리 중",count(Number(state.working!==null))],["완료",count(state.done)]];
    case "dead":return [["대기",count(state.ready.length)],["처리 중",count(Number(state.working!==null))],["실패 보관",count(state.failed.length)]];
    case "groups":return [["장부 기록",count(state.log.length)],["재고팀 읽음",count(state.stock)],["매출팀 읽음",count(state.sales)]];
    case "replay":return [["장부 기록",count(state.log.length)],["기존 팀 읽음",count(state.sales)],["다시 읽음",count(state.replay)]];
    case "schedule":return [["메모리 대기",count(state.ready.length)],["실행 횟수",count(state.stock)],["처리 완료",count(state.done)]];
  }
}

function renderMap(){
  map.setAttribute("viewBox",narrow.matches?"0 0 432 385":"0 0 786 330");
  const points=stationPositions();
  const titles:Record<Station,string>={source:"웹 쇼핑몰",hub:scenes[mode].place,upper:scenes[mode].upper,lower:scenes[mode].lower};
  const lowerNotes={ack:"다음 작업 대기",dead:count(state.failed.length)+" 보관",groups:count(state.sales)+" 읽음",replay:count(state.replay)+" 다시 읽음",schedule:count(state.done)+" 완료"};
  const upperNotes={ack:state.working===null?count(state.done)+" 완료":messageText(state.working)+" 처리 중",dead:state.working===null?"요청 대기":messageText(state.working)+" 처리 중",
    groups:count(state.stock)+" 읽음",replay:count(state.sales)+" 읽음",schedule:count(state.stock)+" 실행"};
  const nodes:Station[]=["source","hub","upper","lower"];
  const pairList=baseRoutes().filter(([from,to])=>!active.slice(1).some((item,i)=>
    [from,to].includes(item)&&[from,to].includes(active[i])));
  routeLayer.replaceChildren(...pairList.map(([from,to])=>svg("path",{class:"route",d:track(from,to)})),
    ...active.slice(1).map((to,i)=>svg("path",{class:"route","data-active":"yes",d:track(active[i],to)})));
  stationLayer.replaceChildren(...nodes.map(role=>{
    const {x,y}=points[role];
    const group=svg("g",{"data-station":role,transform:"translate("+x+" "+y+")"});
    if(role==="hub"){
      group.append(text(logMode()?"읽은 뒤에도 기록이 남아요":"대기 중인 메시지",0,-35,"station-role"));
      group.append(text(titles.hub,0,-13,"station-title"));
      const values=logMode()?state.log:state.ready;
      const visible=logMode()?values.slice(-6):values.slice(0,6);
      for(let i=0;i<6;i++){
        const slot=svg("g",{class:"slot","data-full":String(visible[i]!==undefined),transform:"translate("+(-99+i*34)+" 3)"});
        slot.append(svg("rect",{x:0,y:0,width:29,height:23,rx:3}));
        if(visible[i]!==undefined)slot.append(text(messageText(visible[i]),14.5,15,"slot-label"));
        group.append(slot);
      }
      group.append(text(values.length>6?count(values.length)+" · 6건 표시":count(values.length),
        0,46,"station-note"));
    }else{
      group.append(svg("path",{class:"node-icon",d:iconShapes[role],transform:"translate(0 -17)"}));
      group.append(text(titles[role],0,16,"station-title"));
      group.append(text(role==="source"?"주문 메시지를 보냄":role==="upper"?upperNotes[mode]:lowerNotes[mode],0,35,"station-note"));
    }
    return group;
  }));
}

function render(){
  renderMap();
  must("method-name").textContent=scenes[mode].method;
  must("lesson-action").textContent=title;
  must("lesson-explanation").textContent=detail;
  const nodes=currentStats().map(([label,value])=>{
    const div=document.createElement("div");
    const dt=document.createElement("dt"),dd=document.createElement("dd");
    dt.textContent=label;dd.textContent=value;div.append(dt,dd);return div;
  });
  must("lab-state").replaceChildren(...nodes);
  buttons.one.disabled=busy||!hasRoom();
  buttons.many.disabled=busy||!hasRoom();
  buttons.next.disabled=busy||!canStep();
  buttons.auto.disabled=!automatic&&(busy||!canStep());
  buttons.undo.disabled=busy||!history.length;
  buttons.auto.textContent=automatic?"일시정지":"연속 처리";
  buttons.auto.setAttribute("aria-pressed",String(automatic));
}

function playMotion(change:Transition){
  if(busy)return;
  const before=copy(state);
  busy=true;
  title=change.during;
  detail=reduced.matches?"이동을 생략하고 처리 결과를 보여줍니다.":"번호가 붙은 메시지의 이동을 확인하세요.";
  active=change.moves[0]?.route??[];
  render();
  const finish=()=>{
    state=change.state;
    history.push(before);
    if(history.length>80)history.shift();
    packetLayer.replaceChildren();
    busy=false;
    timeline=undefined;
    title=change.title;detail=change.detail;
    if(!canStep())automatic=false;
    render();
    if(automatic)timer=window.setTimeout(advance,310);
  };
  if(reduced.matches||!change.moves.length){finish();return;}
  const clip=gsap.timeline({paused:true,onComplete:finish});
  change.moves.forEach((move,m)=>{
    const packet=svg("g",{class:"packet",visibility:"hidden"});
    packet.append(svg("rect",{x:-24,y:-11,width:48,height:22,rx:4}),text(move.label??messageText(move.message),0,0,"packet-label"));
    packetLayer.append(packet);
    const segments=move.route.slice(1).map((to,i)=>svg("path",{d:track(move.route[i],to)}));
    const progress={value:0};
    function travel(){
      const fraction=Math.min(segments.length-0.0001,progress.value*segments.length);
      const index=Math.floor(fraction);
      const path=segments[index];
      if(!path)return;
      const point=path.getPointAtLength(path.getTotalLength()*(fraction-index));
      packet.setAttribute("transform","translate("+point.x+" "+point.y+")");
    }
    const start=m*.11;
    clip.call(()=>{travel();packet.setAttribute("visibility","visible");},[],start);
    clip.to(progress,{value:1,duration:.66+(segments.length-1)*.28,ease:"power2.inOut",onUpdate:travel},start);
    clip.call(()=>packet.setAttribute("visibility","hidden"),[],start+.66+(segments.length-1)*.28);
  });
  timeline=clip;
  clip.play(0);
}

function send(requested:number){
  if(busy||!hasRoom())return;
  const next=copy(state);
  const queue=logMode()?next.log:next.ready;
  const amount=Math.min(requested,20-queue.length);
  const added=Array.from({length:amount},()=>next.nextId++);
  queue.push(...added);
  playMotion({state:next,moves:added.map(message=>({message,route:["source","hub"]})),
    during:count(amount)+"을 보내는 중",
    title:logMode()?"주문이 장부에 추가됐어요":"대기열에 작업이 쌓였어요",
    detail:logMode()?"기록에는 순서가 있어요. 이제 필요한 곳에서 자기 위치부터 읽을 수 있습니다.":"담당자가 가져가기 전까지 여기에 남습니다. 한 단계 처리하거나 메시지를 더 보내 보세요."});
}

function advance(){
  if(busy||!canStep())return;
  const next=copy(state);
  if(mode==="ack"||mode==="dead"){
    if(next.working===null){
      const message=next.ready.shift()!;
      next.working=message;
      playMotion({state:next,moves:[{message,route:["hub","upper"]}],during:"담당자가 요청을 받는 중",
        title:messageText(message)+" 작업을 맡았어요",detail:"대기열에서 빠져 담당자에게 갔습니다. 다음 단계에서 성공이나 실패를 알립니다."});
    }else{
      const message=next.working;
      next.working=null;
      if(mode==="ack")next.done++;
      else next.failed.push(message);
      playMotion({state:next,moves:[{message,route:mode==="ack"?["upper","hub"]:["upper","hub","lower"],
        label:mode==="ack"?"ACK":undefined}],during:mode==="ack"?"완료 신호를 돌려보내는 중":"실패 메시지를 옮기는 중",
        title:mode==="ack"?"완료 신호를 받았어요":"실패 보관함으로 옮겼어요",
        detail:mode==="ack"?"RabbitMQ가 처리 완료를 확인해 이 작업을 끝냅니다. 다른 담당자가 같은 요청을 받지 않습니다.":"이 실습에서는 다시 대기열에 넣지 않습니다. 실패한 요청은 따로 남아 원인을 확인할 수 있습니다."});
    }
    return;
  }
  if(mode==="groups"){
    const stock=next.stock<=next.sales;
    const position=stock?next.stock++:next.sales++;
    const team=stock?"재고팀":"매출팀";
    playMotion({state:next,moves:[{message:next.log[position],route:["hub",stock?"upper":"lower"]}],during:team+"이 읽는 중",
      title:team+"이 "+messageText(next.log[position])+"을 읽었어요",detail:"이 팀의 읽은 위치만 앞으로 갑니다. 원래 주문 기록은 그대로 남습니다."});
    return;
  }
  if(mode==="replay"){
    const message=next.log[next.replay++];
    playMotion({state:next,moves:[{message,route:["hub","lower"]}],during:"분석 작업이 예전 기록을 읽는 중",
      title:messageText(message)+"을 다시 읽었어요",detail:"새 분석 작업의 위치만 변했습니다. 기존 매출팀의 위치와 원래 주문 기록은 그대로입니다."});
    return;
  }
  const batch=next.ready.splice(0,3);
  next.done+=batch.length;next.stock++;
  playMotion({state:next,moves:batch.map(message=>({message,route:["hub","upper","lower"]})),during:"스케줄러가 이번 차례의 작업을 꺼내는 중",
    title:"이번 실행에서 "+count(batch.length)+"을 처리했어요",
    detail:"이 예제의 대기열은 앱 메모리에 있습니다. 아직 남은 요청은 스케줄러의 다음 실행에서 꺼냅니다."});
}

function stop(){
  automatic=false;
  clearTimeout(timer);
  render();
}
function select(kind:Mode){
  clearTimeout(timer);
  timeline?.kill();
  timeline=undefined;
  busy=false;automatic=false;history=[];active=[];
  mode=kind;state=initialState(mode);
  title=mode==="replay"?"보존된 주문부터 다시 읽어 볼까요?":"먼저 주문을 한 건 보내세요";
  detail=scenes[kind].intro;
  packetLayer.replaceChildren();
  for(const button of modeButtons)button.setAttribute("aria-pressed",String(button.dataset.mode===kind));
  must("term").textContent=scenes[kind].term;
  must("sample-code").textContent=scenes[kind].code;
  render();
}

for(const button of modeButtons)button.addEventListener("click",()=>select(button.dataset.mode as Mode));
buttons.one.addEventListener("click",()=>send(1));
buttons.many.addEventListener("click",()=>send(5));
buttons.next.addEventListener("click",()=>{stop();advance();});
buttons.auto.addEventListener("click",()=>{
  if(automatic){stop();return;}
  automatic=true;
  advance();
});
buttons.undo.addEventListener("click",()=>{
  if(busy||!history.length)return;
  stop();state=history.pop()!;active=[];
  title="이전 상태로 돌아왔어요";
  detail="메시지와 읽기 위치를 되돌렸습니다.";
  render();
});
must("reset-action").addEventListener("click",()=>select(mode));
narrow.addEventListener("change",()=>{if(!busy)render();});
select("ack");
