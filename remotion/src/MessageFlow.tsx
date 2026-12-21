import {AbsoluteFill, Easing, Interactive, interpolate, useCurrentFrame, useVideoConfig} from "remotion";
import {flows, type Flow, type NodeRole} from "./scenes";

type Point = {x:number; y:number};
const positions: Record<NodeRole, Point> = {
  source: {x:220,y:346}, middle: {x:632,y:346},
  top: {x:1050,y:281}, bottom: {x:1050,y:414}
};
const clamp = {extrapolateLeft:"clamp",extrapolateRight:"clamp"} as const;

function pointAt(from:NodeRole,to:NodeRole,t:number) {
  const a=positions[from], b=positions[to];
  if (a.x===b.x) return {x:a.x+118*Math.sin(Math.PI*t),y:a.y+(b.y-a.y)*t};
  const smooth=t*t*(3-2*t);
  return {x:a.x+(b.x-a.x)*t,y:a.y+(b.y-a.y)*smooth};
}

function Wiring({flow,stageIndex,progress}: {flow:Flow;stageIndex:number;progress:number}) {
  const route=flow.stages[stageIndex].route ?? [];
  const active=route.slice(1).map((to,i)=>[route[i],to] as const);
  const edges=["source:middle","middle:top","middle:bottom"].map(text=>text.split(":") as [NodeRole,NodeRole]);
  if (flow.id==="scheduled") edges.push(["top","bottom"]);
  const outline=(from:NodeRole,to:NodeRole)=>Array.from({length:30},(_,i)=>pointAt(from,to,i/29));
  const percent=progress*Math.max(1,active.length);
  const current=active[Math.min(Math.floor(percent),active.length-1)];
  const packet=current ? pointAt(current[0],current[1],progress===1?1:percent%1) : null;
  return <>
    <svg width={1280} height={290} viewBox="0 208 1280 290" style={{position:"absolute",left:0,top:208,pointerEvents:"none"}} aria-hidden="true">
      {edges.map(([from,to])=><polyline key={from+to} points={outline(from,to).map(p=>p.x+","+p.y).join(" ")}
        stroke="#9eaba6" strokeWidth={3} strokeDasharray="7 9" fill="none"/>)}
      {active.map(([from,to])=><polyline key={from+to} points={outline(from,to).map(p=>p.x+","+p.y).join(" ")}
        stroke={flow.accent} strokeWidth={6} fill="none" strokeLinecap="round"/>)}
    </svg>
    {packet && progress>0.05 && progress<0.97 ? <div style={{
      position:"absolute",left:packet.x,top:packet.y-35,translate:"-50% -50%",zIndex:10,
      background:flow.accent,color:"#fff",borderRadius:4,padding:"7px 14px",
      fontWeight:800,fontSize:25,whiteSpace:"nowrap"
    }}>{flow.stages[stageIndex].packet ?? (flow.id.startsWith("kafka")?"주문 기록":"알림 요청")}</div> : null}
  </>;
}

function DiagramCard({role,title,note,active,color,tint,records}:{
  role:NodeRole;title:string;note:string;active:boolean;color:string;tint:string;records?:readonly string[];
}) {
  const {x,y}=positions[role];
  const central=role==="middle";
  return <div style={{
    position:"absolute",left:x,top:y,translate:"-50% -50%",width:central?314:252,minHeight:central?166:111,
    borderRadius:7,border:active?"3px solid "+color:"2px solid #c9d0c7",
    boxSizing:"border-box",background:central||active?tint:"#ffffff",padding:central?"23px 22px":"16px 18px"
  }}>
    <div style={{fontSize:central?34:31,fontWeight:850,letterSpacing:"-.065em",lineHeight:1.14}}>{title}</div>
    <div style={{fontSize:22,color:"#41565d",marginTop:8,fontWeight:650}}>{note}</div>
    {records && <div style={{display:"flex",gap:6,marginTop:12}}>{records.map((record,i)=>
      <span key={record} style={{fontSize:13.5,fontWeight:780,color:i===2?"white":"#183434",
        background:i===2?color:"#ffffff",borderRadius:6,padding:"3px 5px"}}>{record}</span>)}</div>}
  </div>;
}

export const MessageFlow = ({scene,heading}: {scene:string;heading:string}) => {
  const flow:Flow=flows.find(item=>item.id===scene) ?? flows[0];
  const frame=useCurrentFrame();
  const {fps}=useVideoConfig();
  const stageSpan=Math.round(3.6*fps);
  const stageIndex=Math.min(flow.stages.length-1,Math.floor(frame/stageSpan));
  const current=flow.stages[stageIndex];
  const progress=interpolate(frame%stageSpan,[0,Math.round(1.45*fps)],[0,1],
    {...clamp,easing:Easing.bezier(.3,.05,.22,1)});
  const target=current.route?.at(-1);
  return <AbsoluteFill style={{background:"#f8faf7",color:"#182e34",fontFamily:"system-ui, Malgun Gothic, sans-serif"}}>
    <div style={{position:"absolute",inset:"202px 72px 213px",borderRadius:0,
      backgroundImage:"radial-gradient(#cbd3c7 1px, transparent 1px)",backgroundSize:"16px 16px",
      backgroundColor:"#eaf1ec"}}/>
    <Interactive.Div name="Technology" style={{position:"absolute",left:96,top:52,fontSize:23,fontWeight:800,letterSpacing:".07em",color:"#335050"}}>
      {flow.family}
    </Interactive.Div>
    <Interactive.Div name="Scene title" style={{position:"absolute",left:96,top:83,fontSize:62,letterSpacing:"-.085em",fontWeight:900}}>
      {heading}
    </Interactive.Div>
    <div style={{position:"absolute",top:166,left:98,right:100,display:"flex",alignItems:"center",gap:10}} aria-hidden="true">
      {flow.stages.map((stage,index)=><div key={stage.title} style={{height:5,flex:1,borderRadius:6,background:index<=stageIndex?flow.accent:"#d5d8cc"}}/>)}
      <span style={{fontSize:18,fontWeight:800}}>{stageIndex+1} / {flow.stages.length}</span>
    </div>
    <Wiring flow={flow} stageIndex={stageIndex} progress={progress}/>
    <div style={{position:"absolute",left:110,top:227,fontSize:18,fontWeight:800,color:"#526567"}}>보내는 곳</div>
    <div style={{position:"absolute",left:575,top:227,fontSize:18,fontWeight:800,color:"#526567"}}>메시지를 맡는 곳</div>
    <div style={{position:"absolute",left:940,top:209,fontSize:18,fontWeight:800,color:"#526567"}}>받는 곳</div>
    <DiagramCard role="source" title={flow.nodes[0]} note={current.notes[0]} active={!target} color={flow.accent} tint={flow.tint}/>
    <DiagramCard role="middle" title={flow.nodes[1]} note={current.notes[1]} active={target==="middle"} color={flow.accent} tint={flow.tint} records={current.records}/>
    <DiagramCard role="top" title={flow.nodes[2]} note={current.notes[2]} active={target==="top"} color={flow.accent} tint={flow.tint}/>
    <DiagramCard role="bottom" title={flow.nodes[3]} note={current.notes[3]} active={target==="bottom"} color={flow.accent} tint={flow.tint}/>
    <Interactive.Div name="Step title" style={{position:"absolute",left:98,top:500,fontSize:39,fontWeight:880,letterSpacing:"-.07em"}}>
      {current.title}
    </Interactive.Div>
    <Interactive.Div name="Step explanation" style={{position:"absolute",left:100,top:556,right:100,fontSize:27,fontWeight:600,color:"#334d52",wordBreak:"keep-all"}}>
      {current.detail}
    </Interactive.Div>
    <div style={{position:"absolute",left:100,top:629,background:flow.tint,color:flow.accent,fontSize:24,fontWeight:850,
      padding:"9px 15px",borderRadius:10}}>{current.state}</div>
  </AbsoluteFill>;
};
