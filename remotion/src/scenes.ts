export type NodeRole = "source" | "middle" | "top" | "bottom";
export type Stage = {
  title: string;
  detail: string;
  state: string;
  route?: readonly NodeRole[];
  notes: readonly [string, string, string, string];
  records?: readonly string[];
  packet?: string;
};
export type Flow = {
  id: string;
  label: string;
  family: string;
  accent: string;
  tint: string;
  nodes: readonly [string, string, string, string];
  stages: readonly Stage[];
};

export const FPS = 30;
export const STAGE_SECONDS = 3.6;
export const STAGE_FRAMES = Math.round(FPS * STAGE_SECONDS);
export const FLOW_FRAMES = STAGE_FRAMES * 4;

export const flows = [
  {
    id: "rabbit-ack", label: "알림 보내기", family: "RabbitMQ · ACK",
    accent: "#9b3d22", tint: "#f6ded1",
    nodes: ["온라인 쇼핑몰", "알림 대기열", "알림 담당 A", "알림 담당 B"],
    stages: [
      {title:"주문 확인 알림을 요청합니다", detail:"쇼핑몰은 주문을 받고 알림 요청을 보냅니다.", state:"알림 요청 1건이 생겼어요", notes:["주문 #1042","비어 있음","대기 중","대기 중"], packet:"알림 요청"},
      {title:"요청이 대기열에 들어갑니다", detail:"RabbitMQ는 일할 수 있는 담당자가 생길 때까지 요청을 보관합니다.", state:"알림 대기열에 1건", route:["source","middle"], notes:["보냄","알림 요청 1건","대기 중","대기 중"]},
      {title:"담당 A가 알림을 맡습니다", detail:"담당자 두 명 중 한 명이 받습니다. RabbitMQ는 완료 신호를 기다립니다.", state:"담당 A가 처리 중", route:["middle","top"], notes:["보냄","완료 신호 대기","알림 전송 중","다른 작업 대기"]},
      {title:"완료 신호 뒤 대기열이 비워집니다", detail:"담당 A가 ACK를 보내면 이 요청이 대기열에서 사라집니다.", state:"알림 발송 완료", route:["top","middle"], notes:["보냄","남은 요청 0건","발송 완료","다른 작업 대기"], packet:"완료 · ACK"}
    ]
  },
  {
    id:"rabbit-dlq", label:"실패한 알림 보관", family:"RabbitMQ · DLQ",
    accent:"#923b2c", tint:"#f6dfd3",
    nodes:["주문 앱","알림 대기열","알림 담당자","실패 보관함"],
    stages:[
      {title:"이번 주문은 알림에 실패합니다",detail:"고장 난 알림 서비스에 요청이 도착하는 상황입니다.",state:"실패 시나리오를 시작해요",notes:["주문 #1043","비어 있음","대기 중","기록 없음"]},
      {title:"담당자가 요청을 받습니다",detail:"대기열은 요청을 보내고, 담당자는 전송 오류를 발견합니다.",state:"전송 오류가 발생했어요",route:["source","middle","top"],notes:["보냄","완료 신호 대기","전송 실패","기록 없음"]},
      {title:"실패 신호를 보냅니다",detail:"이 실습에서는 원래 대기열에 즉시 다시 넣지 않도록 설정했습니다.",state:"NACK가 RabbitMQ에 도착해요",route:["top","middle"],notes:["보냄","실패 신호 접수","전송 실패","기록 없음"],packet:"실패 · NACK"},
      {title:"실패한 요청은 따로 보관합니다",detail:"운영자가 실패 보관함에서 원인을 조사하고 재처리 여부를 정할 수 있습니다.",state:"실패 보관함에 1건",route:["middle","bottom"],notes:["보냄","남은 요청 0건","전송 실패","요청 #1043 보관"]}
    ]
  },
  {
    id:"kafka-groups", label:"두 팀이 같은 주문 읽기", family:"Kafka · 소비자 그룹",
    accent:"#17675a", tint:"#d7ece3",
    nodes:["주문 서비스","주문 기록 장부","재고팀","매출팀"],
    stages:[
      {title:"주문이 생겼다는 사실을 기록합니다",detail:"다른 서비스들이 나중에 읽을 수 있도록 주문 사건을 보냅니다.",state:"주문 사건 #1042가 생겼어요",notes:["주문 #1042","주문 토픽","읽기 대기","읽기 대기"],records:["06 · #1040","07 · #1041"]},
      {title:"장부의 한 줄에 주문이 추가됩니다",detail:"Kafka는 이 주문을 2번 줄의 08번 칸에 기록합니다.",state:"2번 줄 08번 칸에 추가",route:["source","middle"],notes:["보냄","파티션 2","읽기 대기","읽기 대기"],records:["06 · #1040","07 · #1041","08 · #1042"]},
      {title:"재고팀이 자기 위치를 기록합니다",detail:"재고를 반영한 뒤 재고팀은 다음에 어디부터 읽을지 저장합니다.",state:"재고팀 읽음 · 기록은 남음",route:["middle","top"],notes:["보냄","파티션 2","다음 위치 09","읽기 대기"],records:["06 · #1040","07 · #1041","08 · #1042"]},
      {title:"매출팀도 같은 기록을 읽습니다",detail:"두 팀은 각각 읽은 위치를 관리합니다. 장부에서는 주문이 지워지지 않습니다.",state:"두 팀이 읽은 뒤에도 08번은 남아요",route:["middle","bottom"],notes:["보냄","파티션 2","다음 위치 09","다음 위치 09"],records:["06 · #1040","07 · #1041","08 · #1042"]}
    ]
  },
  {
    id:"kafka-replay", label:"지난 주문 다시 읽기", family:"Kafka · 리플레이",
    accent:"#245a8a", tint:"#dce7f5",
    nodes:["주문 서비스","주문 기록 장부","기존 매출팀","새 분석팀"],
    stages:[
      {title:"지난 주문이 장부에 남아 있습니다",detail:"주문 #1042는 이미 읽었지만 아직 보존 기간 안에 있습니다.",state:"08번 칸에 주문 #1042가 남아요",notes:["지난 주문","보존 기간 안","다음 위치 09","시작 전"],records:["06 · #1040","07 · #1041","08 · #1042"]},
      {title:"기존 팀의 다음 위치는 09번입니다",detail:"매출팀은 지난 주문까지 읽었으므로 다음 작업은 09번부터 시작합니다.",state:"기존 팀은 09번부터 계속 읽어요",notes:["지난 주문","08번 기록 유지","다음 위치 09","시작 전"],records:["06 · #1040","07 · #1041","08 · #1042"]},
      {title:"새 분석팀은 08번 기록을 찾습니다",detail:"새 분석팀이 독립적으로 읽을 위치를 지정합니다.",state:"새 분석팀만 08번으로 이동",route:["bottom","middle"],notes:["지난 주문","08번 기록 조회","다음 위치 09","08번 위치 지정"],records:["06 · #1040","07 · #1041","08 · #1042"],packet:"08번 조회"},
      {title:"지난 주문을 새 작업에 사용합니다",detail:"새 팀이 당시 기록을 다시 읽고 기존 팀의 읽기 위치는 그대로 둡니다.",state:"08번 읽기 완료 · 기존 팀은 09번",route:["middle","bottom"],notes:["지난 주문","08번 기록 유지","다음 위치 09","08번 다시 읽음"],records:["06 · #1040","07 · #1041","08 · #1042"]}
    ]
  },
  {
    id:"scheduled", label:"정해진 간격에 직접 처리", family:"Spring · @Scheduled",
    accent:"#664083", tint:"#eadef4",
    nodes:["주문 서비스","앱의 메모리 대기열","스케줄러","알림 처리 코드"],
    stages:[
      {title:"주문이 알림 작업을 만듭니다",detail:"비교 실습에서는 앱 안의 메모리 대기열에 작업을 넣습니다.",state:"다음 처리 시각을 기다려요",route:["source","middle"],notes:["주문 #1042","알림 요청 1건","다음 실행 대기","대기 중"]},
      {title:"스케줄러가 대기열을 확인합니다",detail:"직전 실행이 끝난 뒤 10ms가 지나면 다시 확인하도록 설정했습니다.",state:"스케줄러가 작업을 꺼냈어요",route:["middle","top"],notes:["보냄","작업 넘김","지금 실행","대기 중"],packet:"실행 차례"},
      {title:"앱이 자신의 처리 코드를 실행합니다",detail:"한 번의 실행에서 최대 256건을 차례대로 처리합니다.",state:"같은 앱 안에서 처리 중",route:["top","bottom"],notes:["보냄","다음 작업 대기","최대 256건","알림 처리 중"]},
      {title:"끝난 작업은 메모리에서 없어집니다",detail:"앱이 종료되면 이 실습의 미처리 메모리 작업은 사라지고 다시 읽을 기록도 남지 않습니다.",state:"완료 · 메모리 대기 0건",notes:["보냄","비어 있음","다음 실행 대기","처리 완료"]}
    ]
  }
] as const satisfies readonly Flow[];
