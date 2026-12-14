import {Composition} from "remotion";
import {MessageFlow} from "./MessageFlow";

export const RemotionRoot = () => <>
  <Composition id="Rabbit-Ack" component={MessageFlow} width={1280} height={720} fps={30} durationInFrames={432}
    defaultProps={{scene:"rabbit-ack",heading:"알림 보내기"}}/>
  <Composition id="Rabbit-DLQ" component={MessageFlow} width={1280} height={720} fps={30} durationInFrames={432}
    defaultProps={{scene:"rabbit-dlq",heading:"실패한 알림 보관"}}/>
  <Composition id="Kafka-Groups" component={MessageFlow} width={1280} height={720} fps={30} durationInFrames={432}
    defaultProps={{scene:"kafka-groups",heading:"두 팀이 같은 주문 읽기"}}/>
  <Composition id="Kafka-Replay" component={MessageFlow} width={1280} height={720} fps={30} durationInFrames={432}
    defaultProps={{scene:"kafka-replay",heading:"지난 주문 다시 읽기"}}/>
  <Composition id="Spring-Scheduled" component={MessageFlow} width={1280} height={720} fps={30} durationInFrames={432}
    defaultProps={{scene:"scheduled",heading:"정해진 간격에 직접 처리"}}/>
</>;
