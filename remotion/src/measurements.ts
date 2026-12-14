export type Measurement={mode:string;count:number;median:number;min:number;max:number};
export const benchmark: Measurement[]=[
  {
    "mode": "rabbit-ack",
    "count": 100,
    "median": 6.418,
    "min": 5.539,
    "max": 10.233
  },
  {
    "mode": "rabbit-ack",
    "count": 1000,
    "median": 45.516,
    "min": 38.96,
    "max": 60.423
  },
  {
    "mode": "rabbit-ack",
    "count": 10000,
    "median": 415.029,
    "min": 396.709,
    "max": 454.546
  },
  {
    "mode": "rabbit-dlq",
    "count": 100,
    "median": 15.457,
    "min": 11.149,
    "max": 18.418
  },
  {
    "mode": "rabbit-dlq",
    "count": 1000,
    "median": 101.988,
    "min": 95.775,
    "max": 107.306
  },
  {
    "mode": "rabbit-dlq",
    "count": 10000,
    "median": 776.066,
    "min": 728.712,
    "max": 810.933
  },
  {
    "mode": "kafka-groups",
    "count": 100,
    "median": 15.765,
    "min": 13.928,
    "max": 25.437
  },
  {
    "mode": "kafka-groups",
    "count": 1000,
    "median": 50.293,
    "min": 39.398,
    "max": 51.598
  },
  {
    "mode": "kafka-groups",
    "count": 10000,
    "median": 160.086,
    "min": 153.762,
    "max": 314.028
  },
  {
    "mode": "kafka-replay",
    "count": 100,
    "median": 11.122,
    "min": 7.464,
    "max": 11.915
  },
  {
    "mode": "kafka-replay",
    "count": 1000,
    "median": 9.824,
    "min": 6.615,
    "max": 10.574
  },
  {
    "mode": "kafka-replay",
    "count": 10000,
    "median": 17.047,
    "min": 16.484,
    "max": 25.393
  },
  {
    "mode": "scheduled",
    "count": 100,
    "median": 2.367,
    "min": 1.623,
    "max": 7.883
  },
  {
    "mode": "scheduled",
    "count": 1000,
    "median": 33.196,
    "min": 32.479,
    "max": 39.97
  },
  {
    "mode": "scheduled",
    "count": 10000,
    "median": 402.398,
    "min": 398.5,
    "max": 403.493
  }
];
export const benchmarkSource="https://github.com/tete-lab/message-queues-lab/actions/runs/49239261414";
