import {Player, type PlayerRef} from "@remotion/player";
import {useEffect, useRef, useState} from "react";
import {createRoot} from "react-dom/client";
import {MessageFlow} from "./MessageFlow";
import {FLOW_FRAMES, FPS, STAGE_FRAMES, flows} from "./scenes";
import {benchmark, benchmarkSource} from "./measurements";

const colors=["#9b3d22","#a25804","#17675a","#245a8a","#664083"];
const chartNames=["RabbitMQ ACK","RabbitMQ DLQ","Kafka 두 그룹","Kafka 리플레이","Spring @Scheduled"];
const counts=[100,1000,10000];
const displayMs=(value:number)=>value.toLocaleString("ko-KR",{minimumFractionDigits:1,maximumFractionDigits:1});
const displayCount=(value:number)=>value.toLocaleString("ko-KR");
const modes=flows.map(flow=>flow.id);

function PerformanceChart({throughput}: {throughput:boolean}) {
  const canvasRef=useRef<HTMLCanvasElement>(null);
  useEffect(()=>{
    const canvas=canvasRef.current;
    const screen=canvas?.getContext("2d");
    if(!canvas||!screen||!benchmark.length) return;
    const Draw=()=>{
      const width=canvas.clientWidth,height=canvas.clientHeight;
      if (width===0||height===0) return;
      const scale=Math.min(window.devicePixelRatio||1,2);
      canvas.width=Math.round(width*scale);
      canvas.height=Math.round(height*scale);
      screen.setTransform(scale,0,0,scale,0,0);
      const values=benchmark.map(row=>throughput?1000*row.count/row.median:row.median);
      const min=Math.floor(Math.log10(Math.min(...values)));
      const max=Math.max(min+1,Math.ceil(Math.log10(Math.max(...values))));
      const box={left:67,right:width-28,top:24,bottom:height-37};
      const x=(count:number)=>box.left+(box.right-box.left)*(Math.log10(count)-2)/2;
      const y=(value:number)=>box.bottom-(box.bottom-box.top)*(Math.log10(value)-min)/(max-min);
      screen.clearRect(0,0,width,height);
      screen.font="12px system-ui, sans-serif";
      screen.fillStyle="#3e5053";
      screen.textAlign="right";
      for(let exponent=min;exponent<=max;exponent++){
        const tick=10**exponent;
        const ly=y(tick);
        screen.strokeStyle="#cdd5cb";
        screen.lineWidth=1;
        screen.beginPath();
        screen.moveTo(box.left,ly);
        screen.lineTo(box.right,ly);
        screen.stroke();
        screen.fillText(tick.toLocaleString("ko-KR"),box.left-9,ly+4);
      }
      screen.textAlign="center";
      for(const count of counts) screen.fillText(displayCount(count)+"건",x(count),height-11);
      for(let mode=0;mode<modes.length;mode++){
        const rows=benchmark.filter(row=>row.mode===modes[mode]).sort((left,right)=>left.count-right.count);
        const points=rows.map(row=>[x(row.count),y(throughput?1000*row.count/row.median:row.median)] as const);
        if(!points.length) continue;
        screen.lineWidth=2.8;
        screen.strokeStyle=colors[mode];
        screen.fillStyle=colors[mode];
        screen.setLineDash(mode===3?[4,4]:mode===4?[9,5]:[]);
        screen.beginPath();
        points.forEach(([px,py],index)=>index?screen.lineTo(px,py):screen.moveTo(px,py));
        screen.stroke();
        screen.setLineDash([]);
        for(const [px,py] of points){
          screen.beginPath();
          screen.arc(px,py,4.8,0,Math.PI*2);
          screen.fill();
        }
      }
    };
    const observer=new ResizeObserver(Draw);
    observer.observe(canvas);
    Draw();
    return ()=>observer.disconnect();
  },[throughput]);
  return <canvas ref={canvasRef} role="img" aria-label={throughput?"건수별 초당 처리량 로그 그래프":"건수별 배치 완료 시간 로그 그래프"} />;
}

function Measurements(){
  const [throughput,setThroughput]=useState(false);
  return <section className="results" id="measurements">
    <div className="section-heading"><div><h2>건수가 늘면 얼마나 걸릴까요?</h2>
    <p>256바이트 메시지 · 100건, 1,000건, 10,000건 · 각 3회 중앙값</p></div>
    <div className="switch" role="group" aria-label="그래프 지표">
      <button aria-pressed={!throughput} onClick={()=>setThroughput(false)}>완료 시간</button>
      <button aria-pressed={throughput} onClick={()=>setThroughput(true)}>초당 처리량</button>
    </div></div>
    {benchmark.length ? <>
      <div className="chart">
        <h3>{throughput?"초당 처리한 입력 메시지 (건/초)":"배치 전체 완료 시간 (ms)"}</h3>
        <p className="muted">{throughput?"값이 클수록 빠릅니다.":"값이 작을수록 빠릅니다."} 가로·세로 축은 로그 간격입니다.</p>
        <PerformanceChart throughput={throughput}/>
        <ul className="legend">{chartNames.map((label,i)=><li key={label}><span style={{background:colors[i]}}/>{label}</li>)}</ul>
      </div>
      <h3 className="table-title">@Scheduled 대비 완료 시간</h3>
      <p className="muted">괄호 안은 같은 건수의 @Scheduled보다 몇 ms 더 걸렸는지 보여줍니다. 음수면 그만큼 덜 걸렸습니다.</p>
      <div className="table-scroller"><table>
        <thead><tr><th scope="col">입력 건수</th>{chartNames.map(label=><th scope="col" key={label}>{label}</th>)}</tr></thead>
        <tbody>{counts.map(count=>{
          const base=benchmark.find(row=>row.count===count&&row.mode==="scheduled")?.median;
          return <tr key={count}><th scope="row">{displayCount(count)}건</th>{modes.map(mode=>{
            const row=benchmark.find(item=>item.mode===mode&&item.count===count);
            if(!row)return <td key={mode}>—</td>;
            const delta=base===undefined?undefined:row.median-base;
            return <td key={mode}><strong>{displayMs(row.median)} ms</strong>
            {mode!=="scheduled"&&delta!==undefined&&<small>{delta>0?"+":""}{displayMs(delta)} ms</small>}</td>;
          })}</tr>;
        })}</tbody>
      </table></div>
      <details><summary>측정 범위와 재현 방법</summary>
        <ul>
          <li>GitHub Actions의 Linux 러너 한 대에서 Java 21, RabbitMQ 4.1.8, Kafka 3.9.1로 측정했습니다. 워밍업 후 각각 3번 실행했습니다.</li>
          <li>RabbitMQ ACK는 발행 확인과 소비자의 ACK 전송까지, DLQ는 실패 메시지를 보관함에서 확인할 때까지 측정했습니다.</li>
          <li>Kafka 두 그룹은 발행과 두 독립 그룹의 처리·커밋까지 측정했습니다. 입력 100건이면 그룹별 100건씩 읽습니다. 리플레이는 미리 저장된 기록을 읽는 시간이며 발행 시간과 비교 범위가 다릅니다.</li>
          <li>Spring @Scheduled는 같은 JVM 안의 메모리 큐에 넣은 뒤 10ms fixedDelay로 한 번에 최대 256건을 처리합니다. DB, 실제 발송 API, 프로세스 재시작, 다중 복제는 측정 범위에 포함하지 않았습니다.</li>
          <li>재현 명령은 <code>mvn -B -Dtest=BrokerBenchmark test</code>입니다. Docker가 필요합니다. <a href={benchmarkSource}>GitHub Actions 실행과 원본 CSV</a></li>
        </ul>
      </details>
    </> : <p>실측 결과를 불러오지 못했습니다.</p>}
  </section>;
}

function RemotionLesson(){
  const [current,setCurrent]=useState(0);
  const [step,setStep]=useState(0);
  const [frame,setFrame]=useState(0);
  const [playing,setPlaying]=useState(false);
  const player=useRef<PlayerRef>(null);
  const playerShell=useRef<HTMLDivElement>(null);
  const flow=flows[current];
  useEffect(()=>{
    const instance=player.current;
    if(!instance)return;
    const update=(event:{detail:{frame:number}})=>{
      setFrame(event.detail.frame);
      setStep(Math.min(3,Math.floor(event.detail.frame/STAGE_FRAMES)));
    };
    const started=()=>setPlaying(true);
    const stopped=()=>setPlaying(false);
    instance.addEventListener("frameupdate",update);
    instance.addEventListener("play",started);
    instance.addEventListener("pause",stopped);
    instance.addEventListener("ended",stopped);
    return ()=>{
      instance.removeEventListener("frameupdate",update);
      instance.removeEventListener("play",started);
      instance.removeEventListener("pause",stopped);
      instance.removeEventListener("ended",stopped);
    };
  },[current]);
  return <section className="lab" aria-label="Remotion 실습">
      <div className="scenario-switch" role="group" aria-label="시나리오">
        {flows.map((item,index)=><button key={item.id} aria-pressed={index===current}
          onClick={()=>{if(index!==current){setCurrent(index);setStep(0);setFrame(0);setPlaying(false);}}}>{item.label}</button>)}
      </div>
      <div className="lesson">
        <div className="player" ref={playerShell}><Player key={flow.id} ref={player} component={MessageFlow}
          inputProps={{scene:flow.id,heading:flow.label}} compositionWidth={1280} compositionHeight={720}
          durationInFrames={FLOW_FRAMES} fps={FPS} acknowledgeRemotionLicense={false}
          style={{width:"100%",aspectRatio:"16 / 9"}} />
          <div className="play-tools" role="group" aria-label="영상 재생 조작">
            <button type="button" onClick={()=>{if(!playing&&frame===FLOW_FRAMES-1)player.current?.seekTo(0);player.current?.toggle();}}>
              {playing?"일시정지":"재생"}
            </button>
            <input type="range" min={0} max={FLOW_FRAMES-1} value={frame} aria-label="영상 재생 위치"
              onChange={event=>{const next=Number(event.target.value);player.current?.pause();player.current?.seekTo(next);setFrame(next);}} />
            {document.fullscreenEnabled&&<button type="button" onClick={()=>{
              if(document.fullscreenElement===playerShell.current) void document.exitFullscreen();
              else void playerShell.current?.requestFullscreen();
            }}>전체 화면</button>}
          </div>
        </div>
        <div className="reading">
          <p className="technologies">{flow.family}</p>
          <h2>{flow.stages[step].title}</h2>
          <p>{flow.stages[step].detail}</p>
          <p className="status">{flow.stages[step].state}</p>
          <div className="step-buttons" role="group" aria-label="단계 선택">{flow.stages.map((stage,index)=>
            <button key={stage.title} aria-label={String(index+1)+"단계 "+stage.title} aria-pressed={index===step}
              onClick={()=>{player.current?.pause();player.current?.seekTo(index*STAGE_FRAMES);setStep(index);}}>{index+1}</button>)}</div>
        </div>
      </div>
    </section>;
}

function App(){
  return <main className="layout">
    <header className="site-bar">
      <a className="wordmark" href={location.protocol==="file:"?"./message-queues-demo.html":"./index.html"}>메시지 큐 실습</a>
      <nav aria-label="학습 메뉴">
        <a href={location.protocol==="file:"?"./message-queues-demo.html":"./index.html"}>흐름 체험</a>
        <a href="#measurements" aria-current="page">속도 비교</a>
      </nav>
    </header>
    <section className="hero">
      <h1>같은 메시지,<br/>다른 처리 시간</h1>
      <div className="hero-copy"><p>Remotion으로 다섯 가지 흐름을 보고, 실제로 측정한 100건부터 10,000건까지의 처리 시간을 비교합니다.</p>
      <a className="jump" href="#measurements">실측 그래프와 비교표 ↓</a></div>
    </section>
    <RemotionLesson/>
    <Measurements/>
  </main>;
}
const root=document.getElementById("root");
if(root)createRoot(root).render(<App/>);
