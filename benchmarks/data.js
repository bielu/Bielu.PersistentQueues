window.BENCHMARK_DATA = {
  "lastUpdate": 1798359540575,
  "repoUrl": "https://github.com/bielu/Bielu.PersistentQueues",
  "entries": {
    "Regression Benchmarks": [
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "101c9c4e46f49d5b2d744a0fbfae88f95d0a2ca1",
          "message": "Merge pull request #38 from bielu/copilot/investigate-benchmark-issues\n\nFix benchmark PR comments and add weekly performance tracking",
          "timestamp": "2026-04-14T20:30:02Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/101c9c4e46f49d5b2d744a0fbfae88f95d0a2ca1"
        },
        "date": 1776199317702,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 22192381.9,
            "unit": "ns",
            "range": "± 1353844.978583885"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22549418.5,
            "unit": "ns",
            "range": "± 1084183.9878884335"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3898436.5,
            "unit": "ns",
            "range": "± 805663.4038688241"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23941217,
            "unit": "ns",
            "range": "± 1334799.2814419703"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24644887.9,
            "unit": "ns",
            "range": "± 779431.0530732017"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3959855.4,
            "unit": "ns",
            "range": "± 578854.8514302182"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 22952878.3,
            "unit": "ns",
            "range": "± 1568771.405796332"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22260122.9,
            "unit": "ns",
            "range": "± 203165.78288506164"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3833018.6,
            "unit": "ns",
            "range": "± 738216.4729916964"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25152687.25,
            "unit": "ns",
            "range": "± 1325033.866574329"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 26561467.4,
            "unit": "ns",
            "range": "± 2418837.883592098"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4089954,
            "unit": "ns",
            "range": "± 320466.7130202449"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 244394316,
            "unit": "ns",
            "range": "± 10904307.614753515"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 254544803.6,
            "unit": "ns",
            "range": "± 8491979.950260999"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 75470231,
            "unit": "ns",
            "range": "± 3828375.287176054"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 427707960.6,
            "unit": "ns",
            "range": "± 85471086.66384985"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 357412005.5,
            "unit": "ns",
            "range": "± 1613723.8469514127"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 84873695.3,
            "unit": "ns",
            "range": "± 6318704.259545204"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 289411343.6,
            "unit": "ns",
            "range": "± 10401560.103274282"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 333199410.5,
            "unit": "ns",
            "range": "± 6724728.773518676"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 80968064,
            "unit": "ns",
            "range": "± 3795850.22043222"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 470865894.5,
            "unit": "ns",
            "range": "± 120862139.69756684"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 483663819.5,
            "unit": "ns",
            "range": "± 2766622.920473563"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 90421265.5,
            "unit": "ns",
            "range": "± 4055009.655944977"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f8b318394ab8d15ef662075dd5e2dc0e723b4e08",
          "message": "Update benchmark results in README [no-ci]\n\nUpdated benchmark results and added a link to the latest benchmarks.",
          "timestamp": "2026-04-14T20:49:04Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/f8b318394ab8d15ef662075dd5e2dc0e723b4e08"
        },
        "date": 1776568258001,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 22566234.5,
            "unit": "ns",
            "range": "± 439853.91058282065"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24856653.2,
            "unit": "ns",
            "range": "± 2590009.8107035616"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4064344.8,
            "unit": "ns",
            "range": "± 767992.8550101882"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25924742.25,
            "unit": "ns",
            "range": "± 1571041.9065444807"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24975235,
            "unit": "ns",
            "range": "± 846017.5667486659"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4750674,
            "unit": "ns",
            "range": "± 842083.3851742356"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 23564199.5,
            "unit": "ns",
            "range": "± 2773235.0057439236"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23343030.9,
            "unit": "ns",
            "range": "± 1111462.938877091"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4679277.5,
            "unit": "ns",
            "range": "± 1325333.6514185776"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27023889.5,
            "unit": "ns",
            "range": "± 229180.77807922722"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27805928.4,
            "unit": "ns",
            "range": "± 960899.9341670807"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4665179.9,
            "unit": "ns",
            "range": "± 1258447.650159632"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 244585731.2,
            "unit": "ns",
            "range": "± 8601526.001244733"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 261118936.4,
            "unit": "ns",
            "range": "± 1610948.929403195"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76600829,
            "unit": "ns",
            "range": "± 3393889.990088512"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 441677441.3,
            "unit": "ns",
            "range": "± 85766460.0089492"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 364387546.5,
            "unit": "ns",
            "range": "± 5122138.938688863"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 83459487.5,
            "unit": "ns",
            "range": "± 1592056.678186008"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 294822780.4,
            "unit": "ns",
            "range": "± 9283072.846723778"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 339400243,
            "unit": "ns",
            "range": "± 2299291.1371218306"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 89741729.5,
            "unit": "ns",
            "range": "± 1998738.4283029633"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 520612500.5,
            "unit": "ns",
            "range": "± 120320486.0227407"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 480697761.8,
            "unit": "ns",
            "range": "± 12319382.874906952"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 95794932,
            "unit": "ns",
            "range": "± 2768485.664572421"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1777173098982,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 20078653,
            "unit": "ns",
            "range": "± 1035405.546864609"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 20970985.4,
            "unit": "ns",
            "range": "± 1943732.208932676"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3290230.2,
            "unit": "ns",
            "range": "± 710500.6822753233"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21958380.4,
            "unit": "ns",
            "range": "± 481428.5523027275"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21314720.75,
            "unit": "ns",
            "range": "± 515332.3923788574"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3773860.3,
            "unit": "ns",
            "range": "± 593233.8753174838"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 20451896.25,
            "unit": "ns",
            "range": "± 320472.6060392422"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 20728001.75,
            "unit": "ns",
            "range": "± 1239369.7949485928"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3465980.8,
            "unit": "ns",
            "range": "± 861868.9554277959"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24422824.4,
            "unit": "ns",
            "range": "± 2657578.5179376733"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24934433.75,
            "unit": "ns",
            "range": "± 2584950.3625812465"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4188401,
            "unit": "ns",
            "range": "± 368420.97793217475"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 230133552.1,
            "unit": "ns",
            "range": "± 12378387.08157203"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 266112495.9,
            "unit": "ns",
            "range": "± 3036353.6590270246"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 74686997.25,
            "unit": "ns",
            "range": "± 881740.182405367"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 349293886,
            "unit": "ns",
            "range": "± 118803305.65568173"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 365307272.6,
            "unit": "ns",
            "range": "± 13876819.845373427"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76560138.5,
            "unit": "ns",
            "range": "± 1996459.2974928557"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 291113003.4,
            "unit": "ns",
            "range": "± 13509977.399557346"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 334653143.25,
            "unit": "ns",
            "range": "± 5689864.558155456"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 78545437.75,
            "unit": "ns",
            "range": "± 1564277.5451511953"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 518571284.7,
            "unit": "ns",
            "range": "± 97499666.39704284"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 493730868.2,
            "unit": "ns",
            "range": "± 9760546.9862432"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83271016,
            "unit": "ns",
            "range": "± 1973950.4543962935"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1777777960462,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 22356663.8,
            "unit": "ns",
            "range": "± 1686996.9875441983"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22389983.3,
            "unit": "ns",
            "range": "± 631664.063998974"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3949331.2,
            "unit": "ns",
            "range": "± 712322.797655459"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25715872.7,
            "unit": "ns",
            "range": "± 1066466.5114447805"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24529591.5,
            "unit": "ns",
            "range": "± 270240.9159126969"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3919739.25,
            "unit": "ns",
            "range": "± 249049.98814478322"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 24395493.5,
            "unit": "ns",
            "range": "± 2043843.8431569326"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23644578,
            "unit": "ns",
            "range": "± 924473.8431003154"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4184510.6,
            "unit": "ns",
            "range": "± 841827.9337942523"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24975879,
            "unit": "ns",
            "range": "± 895284.1333169041"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25684275.25,
            "unit": "ns",
            "range": "± 357447.93780668254"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4454474.7,
            "unit": "ns",
            "range": "± 431006.1083670393"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 246801777.75,
            "unit": "ns",
            "range": "± 6650737.659761979"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 264860572.5,
            "unit": "ns",
            "range": "± 4610826.030659655"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76405277,
            "unit": "ns",
            "range": "± 3775289.666807237"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 415274807.9,
            "unit": "ns",
            "range": "± 92856889.28797871"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 366215512.3,
            "unit": "ns",
            "range": "± 6019968.036919481"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 81926102.25,
            "unit": "ns",
            "range": "± 2295496.4676171727"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 292004672.3,
            "unit": "ns",
            "range": "± 12516023.39672658"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 329276004.75,
            "unit": "ns",
            "range": "± 2242289.3586654356"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83112678.75,
            "unit": "ns",
            "range": "± 1589054.6000232077"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 507652537.75,
            "unit": "ns",
            "range": "± 107701861.83720447"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 477987249.5,
            "unit": "ns",
            "range": "± 16297793.804063682"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 93100774.75,
            "unit": "ns",
            "range": "± 1396173.9988703353"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1778382787256,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 238196996.8,
            "unit": "ns",
            "range": "± 300695685.47275776"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23156469.2,
            "unit": "ns",
            "range": "± 1576786.3418035433"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3649322,
            "unit": "ns",
            "range": "± 842601.474336771"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25333336.25,
            "unit": "ns",
            "range": "± 1075251.3407042327"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26205420.5,
            "unit": "ns",
            "range": "± 1320268.3066823955"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 5540065.1,
            "unit": "ns",
            "range": "± 1876151.9118123937"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 23130939.6,
            "unit": "ns",
            "range": "± 1523358.061480885"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23250034.5,
            "unit": "ns",
            "range": "± 1154385.557899093"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4682470.2,
            "unit": "ns",
            "range": "± 1494144.3075122295"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24943332.9,
            "unit": "ns",
            "range": "± 1453182.5116222668"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 26640271.1,
            "unit": "ns",
            "range": "± 1579352.4673423283"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4642845.4,
            "unit": "ns",
            "range": "± 577355.4634216256"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 247276857.8,
            "unit": "ns",
            "range": "± 4693447.235250302"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 259614283.9,
            "unit": "ns",
            "range": "± 10317578.459567599"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 77332552,
            "unit": "ns",
            "range": "± 2215114.4803735693"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 342242893.7,
            "unit": "ns",
            "range": "± 126134790.87699041"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 358172600,
            "unit": "ns",
            "range": "± 3802145.9767099507"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 83810750.5,
            "unit": "ns",
            "range": "± 3076009.4909262983"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 287926432,
            "unit": "ns",
            "range": "± 6110547.761771771"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 334867150,
            "unit": "ns",
            "range": "± 3955077.682738229"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 88230955.5,
            "unit": "ns",
            "range": "± 2397598.6112965196"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 500068344.5,
            "unit": "ns",
            "range": "± 117517428.09539676"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 483885189.6,
            "unit": "ns",
            "range": "± 10628213.421300557"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 97456577.25,
            "unit": "ns",
            "range": "± 4700314.13830887"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1778987603402,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 20956378.6,
            "unit": "ns",
            "range": "± 984557.8471813122"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21782602.1,
            "unit": "ns",
            "range": "± 540060.5003004756"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3652477.1,
            "unit": "ns",
            "range": "± 658573.4013792996"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23142922.8,
            "unit": "ns",
            "range": "± 825508.7181754654"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25858357.6,
            "unit": "ns",
            "range": "± 2638497.199475262"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4206683.8,
            "unit": "ns",
            "range": "± 784791.9429072906"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 20943969.25,
            "unit": "ns",
            "range": "± 411530.5483042338"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 21492496.8,
            "unit": "ns",
            "range": "± 607475.1963584193"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4176215,
            "unit": "ns",
            "range": "± 1282925.46687444"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23646763.4,
            "unit": "ns",
            "range": "± 740291.129279083"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24606569.3,
            "unit": "ns",
            "range": "± 784943.8375703704"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4475847.3,
            "unit": "ns",
            "range": "± 272407.66160058713"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 239839065.6,
            "unit": "ns",
            "range": "± 9358939.929281777"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 253974301,
            "unit": "ns",
            "range": "± 4614245.203937368"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 73365364.75,
            "unit": "ns",
            "range": "± 1064890.2339222182"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 394620474.6,
            "unit": "ns",
            "range": "± 118901531.04419214"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 348821690.75,
            "unit": "ns",
            "range": "± 4409548.9177988395"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 80847203.75,
            "unit": "ns",
            "range": "± 2436556.0395746254"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 291074864.2,
            "unit": "ns",
            "range": "± 11232243.242090832"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 339351474.75,
            "unit": "ns",
            "range": "± 2458043.8077528747"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 89365208,
            "unit": "ns",
            "range": "± 1568184.1629240063"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 473800817,
            "unit": "ns",
            "range": "± 131562703.56200847"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 489101572.7,
            "unit": "ns",
            "range": "± 5850968.5594936935"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 91864031.75,
            "unit": "ns",
            "range": "± 2586466.629028667"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1779592458253,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 26090060.25,
            "unit": "ns",
            "range": "± 1584057.5712802391"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 27084685.5,
            "unit": "ns",
            "range": "± 515223.3557705823"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3936287.5,
            "unit": "ns",
            "range": "± 903451.8046597727"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22891004.7,
            "unit": "ns",
            "range": "± 995613.1217627658"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26168672.75,
            "unit": "ns",
            "range": "± 1010327.2263589901"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4136831.2,
            "unit": "ns",
            "range": "± 568052.2274357349"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 26172380.9,
            "unit": "ns",
            "range": "± 1176607.625920298"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25878094.8,
            "unit": "ns",
            "range": "± 2031280.2484347648"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4405227.2,
            "unit": "ns",
            "range": "± 616154.8488660946"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27063580,
            "unit": "ns",
            "range": "± 531374.0783917359"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27277650.5,
            "unit": "ns",
            "range": "± 2017619.4835638606"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 5002275.5,
            "unit": "ns",
            "range": "± 730628.7777866405"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 274863401,
            "unit": "ns",
            "range": "± 14553731.259671573"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 294105846.9,
            "unit": "ns",
            "range": "± 16599549.06299285"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76081932.25,
            "unit": "ns",
            "range": "± 3205898.9396685995"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 477279573.8,
            "unit": "ns",
            "range": "± 107860562.97378317"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 364265894,
            "unit": "ns",
            "range": "± 6748892.067915296"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 82027961.5,
            "unit": "ns",
            "range": "± 5074476.032249142"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 307634247,
            "unit": "ns",
            "range": "± 10586517.729489641"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 338260584.5,
            "unit": "ns",
            "range": "± 5974950.078261101"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 85005368.25,
            "unit": "ns",
            "range": "± 1951128.0779551393"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 510856562,
            "unit": "ns",
            "range": "± 107198825.86638567"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 490617522.5,
            "unit": "ns",
            "range": "± 5261061.091820166"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 94598595.75,
            "unit": "ns",
            "range": "± 2263803.34364676"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1780197317217,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 15604341.3,
            "unit": "ns",
            "range": "± 652217.713154281"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 15946471.75,
            "unit": "ns",
            "range": "± 317122.0245808386"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3393854.9,
            "unit": "ns",
            "range": "± 992376.2771793267"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 17405651.4,
            "unit": "ns",
            "range": "± 668544.7674346872"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 20079703.25,
            "unit": "ns",
            "range": "± 2956877.1322042197"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3445378.4,
            "unit": "ns",
            "range": "± 309141.33868313377"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 15591647,
            "unit": "ns",
            "range": "± 841680.5605117261"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 16932941.6,
            "unit": "ns",
            "range": "± 1438638.1609028033"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3260782.9,
            "unit": "ns",
            "range": "± 833569.3173688676"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 18296186.25,
            "unit": "ns",
            "range": "± 1010543.9414112167"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 28126854.2,
            "unit": "ns",
            "range": "± 7795850.386929171"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3761459.8,
            "unit": "ns",
            "range": "± 560421.9593892623"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 220170599.25,
            "unit": "ns",
            "range": "± 2596519.797872192"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 256351095,
            "unit": "ns",
            "range": "± 1988803.8585282024"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 66673998,
            "unit": "ns",
            "range": "± 1291029.538485855"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 406791095.7,
            "unit": "ns",
            "range": "± 94825887.9826842"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 354571111.6,
            "unit": "ns",
            "range": "± 7882100.969433169"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 87452062.6,
            "unit": "ns",
            "range": "± 24966704.626687054"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 296974470.3,
            "unit": "ns",
            "range": "± 9664563.026162522"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 342591421.75,
            "unit": "ns",
            "range": "± 4032041.1945074317"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 82092158.5,
            "unit": "ns",
            "range": "± 11796381.338413255"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 465616644.8,
            "unit": "ns",
            "range": "± 102287266.70149639"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 493091218.4,
            "unit": "ns",
            "range": "± 11008274.43772857"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83033404.75,
            "unit": "ns",
            "range": "± 4421113.476466336"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1780802133860,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 22692937.8,
            "unit": "ns",
            "range": "± 1354672.412848287"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21594570,
            "unit": "ns",
            "range": "± 1212962.165891418"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3038017.75,
            "unit": "ns",
            "range": "± 130632.52384551865"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23346405.8,
            "unit": "ns",
            "range": "± 552662.1099186193"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25510455.9,
            "unit": "ns",
            "range": "± 3440108.600855255"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3793952.5,
            "unit": "ns",
            "range": "± 121449.13394092195"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 20338223.25,
            "unit": "ns",
            "range": "± 59707.616177363285"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 21387867.8,
            "unit": "ns",
            "range": "± 965850.570893966"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3756134.8,
            "unit": "ns",
            "range": "± 780448.5597210748"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24217082.7,
            "unit": "ns",
            "range": "± 886297.0959394485"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24085841.75,
            "unit": "ns",
            "range": "± 334290.12436841446"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3859505,
            "unit": "ns",
            "range": "± 368991.9456203166"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 240543687.6,
            "unit": "ns",
            "range": "± 9836653.069911754"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 261014321,
            "unit": "ns",
            "range": "± 664923.8925325715"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 72167800,
            "unit": "ns",
            "range": "± 753408.0521209384"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 427429136.4,
            "unit": "ns",
            "range": "± 97353487.73849475"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 369105080.7,
            "unit": "ns",
            "range": "± 11314184.81143795"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 80119854.25,
            "unit": "ns",
            "range": "± 3948979.1416148194"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 286199345.5,
            "unit": "ns",
            "range": "± 12345019.33813721"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 335879256,
            "unit": "ns",
            "range": "± 5516538.396646895"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 82486193,
            "unit": "ns",
            "range": "± 1172173.4760441817"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 527684132.8,
            "unit": "ns",
            "range": "± 111435889.82491541"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 481018498.5,
            "unit": "ns",
            "range": "± 1837044.3827955455"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 86492899,
            "unit": "ns",
            "range": "± 3992745.6806872054"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1781406979534,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 21508408.25,
            "unit": "ns",
            "range": "± 305879.28439105407"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22982088.25,
            "unit": "ns",
            "range": "± 361907.2159991425"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3705116.7,
            "unit": "ns",
            "range": "± 935217.3107557409"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26458912.4,
            "unit": "ns",
            "range": "± 2789518.085830024"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24330346,
            "unit": "ns",
            "range": "± 529471.0238181122"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4088963.4,
            "unit": "ns",
            "range": "± 557131.8960141306"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 21649165.25,
            "unit": "ns",
            "range": "± 605828.3860904148"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22613534.25,
            "unit": "ns",
            "range": "± 676513.011832182"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3817524.1,
            "unit": "ns",
            "range": "± 717514.5328502413"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25921399.9,
            "unit": "ns",
            "range": "± 393673.9860141892"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24575691.75,
            "unit": "ns",
            "range": "± 727640.2709358404"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4456831.3,
            "unit": "ns",
            "range": "± 361896.27023734304"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 243299780.6,
            "unit": "ns",
            "range": "± 5992839.611512751"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 253277038,
            "unit": "ns",
            "range": "± 7998074.12244902"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 77120838.5,
            "unit": "ns",
            "range": "± 6389540.985858178"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 390956339.2,
            "unit": "ns",
            "range": "± 81007740.6665117"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 355795413.5,
            "unit": "ns",
            "range": "± 3203708.2472594683"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 83894064.1,
            "unit": "ns",
            "range": "± 3314234.9542493667"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 296488610.5,
            "unit": "ns",
            "range": "± 1841898.6350524288"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 336106182.1,
            "unit": "ns",
            "range": "± 3185508.8758833804"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 80798057,
            "unit": "ns",
            "range": "± 2032383.0362580933"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 500934916.75,
            "unit": "ns",
            "range": "± 108468992.83433981"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 486213021.2,
            "unit": "ns",
            "range": "± 12667794.061361304"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 91307575.7,
            "unit": "ns",
            "range": "± 4963516.12182757"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1782011809098,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 23026069.5,
            "unit": "ns",
            "range": "± 1687085.065460097"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23813365,
            "unit": "ns",
            "range": "± 501284.2849601412"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3704347.4,
            "unit": "ns",
            "range": "± 776116.8021105458"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25313561.25,
            "unit": "ns",
            "range": "± 755852.1646646585"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24545721.75,
            "unit": "ns",
            "range": "± 681113.937947426"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4234396.9,
            "unit": "ns",
            "range": "± 504765.8561450051"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 22579322.5,
            "unit": "ns",
            "range": "± 792544.2954378007"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23323530.25,
            "unit": "ns",
            "range": "± 332360.1158636768"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3872410.1,
            "unit": "ns",
            "range": "± 954578.2563641914"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 26755091.5,
            "unit": "ns",
            "range": "± 528209.2506286374"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 26259373.2,
            "unit": "ns",
            "range": "± 2074393.540747319"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4354674.5,
            "unit": "ns",
            "range": "± 105214.96485608246"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 242920269.5,
            "unit": "ns",
            "range": "± 7564770.848085122"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 258004228.5,
            "unit": "ns",
            "range": "± 8816586.833642485"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76736798,
            "unit": "ns",
            "range": "± 1336111.4598258636"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 417566435.1,
            "unit": "ns",
            "range": "± 87201675.18499412"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 352793574.25,
            "unit": "ns",
            "range": "± 3741257.927124367"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 83216033.25,
            "unit": "ns",
            "range": "± 3719778.072970427"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 293025398.5,
            "unit": "ns",
            "range": "± 5463628.592649577"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 345746224.4,
            "unit": "ns",
            "range": "± 5839730.054742711"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 92920459.4,
            "unit": "ns",
            "range": "± 9805498.95887011"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 492657130.8,
            "unit": "ns",
            "range": "± 126172041.34142648"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 487845307.8,
            "unit": "ns",
            "range": "± 7874186.228396919"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 89908371,
            "unit": "ns",
            "range": "± 2359122.630635028"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "committer": {
            "name": "Arkadiusz biel",
            "username": "bielu",
            "email": "bielu@bielu.com.pl"
          },
          "id": "02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3",
          "message": "bump packages",
          "timestamp": "2026-04-22T18:24:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/02a0a8bd61ffb7ea18c86d9d479d270cebbe25a3"
        },
        "date": 1782616471045,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 23319136.4,
            "unit": "ns",
            "range": "± 1863659.4509302927"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22692280.9,
            "unit": "ns",
            "range": "± 843306.6592549831"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3823961.2,
            "unit": "ns",
            "range": "± 709370.8733544815"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25496614,
            "unit": "ns",
            "range": "± 2606549.3114392636"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23945705.4,
            "unit": "ns",
            "range": "± 2326312.491602386"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4256120.6,
            "unit": "ns",
            "range": "± 829533.7139979906"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 25478110.25,
            "unit": "ns",
            "range": "± 2329063.1744754333"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24507534.5,
            "unit": "ns",
            "range": "± 2230268.001504752"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4177756.25,
            "unit": "ns",
            "range": "± 701115.3678667418"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24456918,
            "unit": "ns",
            "range": "± 1858981.4383528687"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25628208.9,
            "unit": "ns",
            "range": "± 1157079.9662021203"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4193985.25,
            "unit": "ns",
            "range": "± 432746.249470653"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 250407997.6,
            "unit": "ns",
            "range": "± 6675301.960181674"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 259244487,
            "unit": "ns",
            "range": "± 1774795.4176235825"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 84648860.1,
            "unit": "ns",
            "range": "± 14306191.946204599"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 386967086.8,
            "unit": "ns",
            "range": "± 117835718.93885243"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 365993067.9,
            "unit": "ns",
            "range": "± 14210649.191306964"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 80230699.75,
            "unit": "ns",
            "range": "± 4788729.840013485"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 289344245,
            "unit": "ns",
            "range": "± 5045504.27416811"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 342602379.8,
            "unit": "ns",
            "range": "± 7473941.799122314"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 84103960,
            "unit": "ns",
            "range": "± 2612870.5397215276"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 516485166,
            "unit": "ns",
            "range": "± 115028623.28376487"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 486530057.4,
            "unit": "ns",
            "range": "± 10573876.145469068"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 94533226.5,
            "unit": "ns",
            "range": "± 3189072.363646154"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "4c1c41286838a61f30f4969d936fd07b83df2f62",
          "message": "Merge pull request #51 from bielu/refactor/improve-usage-of-zone-tree\n\nRefactor/improve usage of zone tree",
          "timestamp": "2026-07-04T15:45:47+01:00",
          "tree_id": "e8b724878305c7102648b169779b221092aa0a91",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/4c1c41286838a61f30f4969d936fd07b83df2f62"
        },
        "date": 1783176549116,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 24214829.2,
            "unit": "ns",
            "range": "± 2849040.6573751625"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24711068.4,
            "unit": "ns",
            "range": "± 2987830.8068333287"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4202879.1,
            "unit": "ns",
            "range": "± 993719.9292030425"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25513878.4,
            "unit": "ns",
            "range": "± 2899877.147058096"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24822550.25,
            "unit": "ns",
            "range": "± 1176502.0217079597"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4374834.75,
            "unit": "ns",
            "range": "± 699436.1922512422"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 23158865.6,
            "unit": "ns",
            "range": "± 1394933.2878336154"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23363846.6,
            "unit": "ns",
            "range": "± 1325242.5879671238"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4587379.4,
            "unit": "ns",
            "range": "± 1180379.2058916066"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27911680.25,
            "unit": "ns",
            "range": "± 1952170.514253024"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24815372.5,
            "unit": "ns",
            "range": "± 537913.2333998362"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4346941.6,
            "unit": "ns",
            "range": "± 528086.9426593505"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 243287379.6,
            "unit": "ns",
            "range": "± 13783769.284112792"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 260940227.25,
            "unit": "ns",
            "range": "± 996186.708523516"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76084373.25,
            "unit": "ns",
            "range": "± 804571.1332137865"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 439457865.2,
            "unit": "ns",
            "range": "± 98162561.9763074"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 363725979.9,
            "unit": "ns",
            "range": "± 14239675.453961663"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 88833427.2,
            "unit": "ns",
            "range": "± 5245190.485573875"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 298109813.75,
            "unit": "ns",
            "range": "± 4225724.262990615"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 333232913.75,
            "unit": "ns",
            "range": "± 6039915.5873829"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 92800349.2,
            "unit": "ns",
            "range": "± 8052413.453212502"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 483118704.4,
            "unit": "ns",
            "range": "± 99462342.72319633"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 490876300.3,
            "unit": "ns",
            "range": "± 7948548.827978772"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 92432180.75,
            "unit": "ns",
            "range": "± 4459008.335600072"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f839116ced0bc3237724312f60017668d3320627",
          "message": "Merge pull request #50 from bielu/dependabot/github_actions/actions/checkout-7\n\nBump actions/checkout from 6 to 7",
          "timestamp": "2026-07-04T17:18:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/f839116ced0bc3237724312f60017668d3320627"
        },
        "date": 1783221088714,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 15154294,
            "unit": "ns",
            "range": "± 557491.5646124163"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 16571154.8,
            "unit": "ns",
            "range": "± 560209.5484514701"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3213025.3,
            "unit": "ns",
            "range": "± 1055896.052449151"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 20146378,
            "unit": "ns",
            "range": "± 1975900.7258552997"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 19110236.25,
            "unit": "ns",
            "range": "± 1893932.157143153"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3385711,
            "unit": "ns",
            "range": "± 401954.5469150295"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 16133798.6,
            "unit": "ns",
            "range": "± 486880.7821893364"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 17080120.5,
            "unit": "ns",
            "range": "± 477700.44031223166"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3744964,
            "unit": "ns",
            "range": "± 797351.303124915"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 19717775,
            "unit": "ns",
            "range": "± 1995000.1938518703"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 28900636.4,
            "unit": "ns",
            "range": "± 7871074.897150725"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3683241.75,
            "unit": "ns",
            "range": "± 289737.016023583"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 222611523.5,
            "unit": "ns",
            "range": "± 3927459.233577182"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 253804618.4,
            "unit": "ns",
            "range": "± 6825677.334775561"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 67229392,
            "unit": "ns",
            "range": "± 941963.150422563"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 352020044.8,
            "unit": "ns",
            "range": "± 85045476.38631944"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 356149612.75,
            "unit": "ns",
            "range": "± 8193755.32900116"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76941544.75,
            "unit": "ns",
            "range": "± 2132061.4819601825"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 283051424.8,
            "unit": "ns",
            "range": "± 8783402.115297306"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 342461247,
            "unit": "ns",
            "range": "± 1218005.856648344"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 78213445.75,
            "unit": "ns",
            "range": "± 2622202.7351572667"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 443039169,
            "unit": "ns",
            "range": "± 92160369.6145542"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 496371477.5,
            "unit": "ns",
            "range": "± 8000604.829267878"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 84806652.5,
            "unit": "ns",
            "range": "± 4233604.622998586"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f839116ced0bc3237724312f60017668d3320627",
          "message": "Merge pull request #50 from bielu/dependabot/github_actions/actions/checkout-7\n\nBump actions/checkout from 6 to 7",
          "timestamp": "2026-07-04T17:18:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/f839116ced0bc3237724312f60017668d3320627"
        },
        "date": 1783825735864,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 22201351.5,
            "unit": "ns",
            "range": "± 2056916.2321756082"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22998749.7,
            "unit": "ns",
            "range": "± 651711.7547894161"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3852086.2,
            "unit": "ns",
            "range": "± 1092712.9037421953"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25687175.2,
            "unit": "ns",
            "range": "± 1554213.21280518"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24459008.7,
            "unit": "ns",
            "range": "± 1012578.4830427713"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4199222,
            "unit": "ns",
            "range": "± 309158.38604508206"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 22829593.8,
            "unit": "ns",
            "range": "± 1369135.543144542"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22386943,
            "unit": "ns",
            "range": "± 461238.25336803973"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4161344.3,
            "unit": "ns",
            "range": "± 761306.7252127752"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24549300.3,
            "unit": "ns",
            "range": "± 1175142.1581411758"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24858288.4,
            "unit": "ns",
            "range": "± 612947.9316159735"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4118804.5,
            "unit": "ns",
            "range": "± 348607.80699519627"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 242754655.1,
            "unit": "ns",
            "range": "± 5338129.765471686"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 260599954,
            "unit": "ns",
            "range": "± 1390749.096144772"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 75058453.75,
            "unit": "ns",
            "range": "± 1262434.6437106822"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 439634472.4,
            "unit": "ns",
            "range": "± 100509651.64232945"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 368767492.2,
            "unit": "ns",
            "range": "± 11222750.081014289"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 83866490.75,
            "unit": "ns",
            "range": "± 1892643.4005570754"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 291343227.9,
            "unit": "ns",
            "range": "± 7501778.09809903"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 338419410,
            "unit": "ns",
            "range": "± 3711915.8261098135"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 85154423.5,
            "unit": "ns",
            "range": "± 705187.4356531035"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 468292896.2,
            "unit": "ns",
            "range": "± 112944098.04489465"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 486402140.2,
            "unit": "ns",
            "range": "± 12979240.743485814"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 95820335.5,
            "unit": "ns",
            "range": "± 2420701.4872769145"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f839116ced0bc3237724312f60017668d3320627",
          "message": "Merge pull request #50 from bielu/dependabot/github_actions/actions/checkout-7\n\nBump actions/checkout from 6 to 7",
          "timestamp": "2026-07-04T17:18:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/f839116ced0bc3237724312f60017668d3320627"
        },
        "date": 1784430543577,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 28332250.5,
            "unit": "ns",
            "range": "± 2146819.9652100937"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 29723202.5,
            "unit": "ns",
            "range": "± 3336600.480668985"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4579924.9,
            "unit": "ns",
            "range": "± 602257.159574961"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26564123.25,
            "unit": "ns",
            "range": "± 1076176.0102227316"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 36891564.6,
            "unit": "ns",
            "range": "± 3859535.8215144603"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4872863,
            "unit": "ns",
            "range": "± 544505.2764984621"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 26290481.4,
            "unit": "ns",
            "range": "± 1691138.3739831285"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 29301910.2,
            "unit": "ns",
            "range": "± 2873030.6401750576"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4770242.8,
            "unit": "ns",
            "range": "± 1609501.77582496"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 33578177.6,
            "unit": "ns",
            "range": "± 1695171.8323670907"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 42066137,
            "unit": "ns",
            "range": "± 7234875.225795881"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4734164.1,
            "unit": "ns",
            "range": "± 360997.67693269165"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 277331612.5,
            "unit": "ns",
            "range": "± 20723129.326612983"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 301144184.3,
            "unit": "ns",
            "range": "± 14257778.2791691"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 79704430.5,
            "unit": "ns",
            "range": "± 1839702.4153042615"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 498875609,
            "unit": "ns",
            "range": "± 128177841.608695"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 410324858.4,
            "unit": "ns",
            "range": "± 27491143.621048346"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 101553863.3,
            "unit": "ns",
            "range": "± 14053026.337556288"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 333425733.6,
            "unit": "ns",
            "range": "± 13524371.486432182"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 347150082.8,
            "unit": "ns",
            "range": "± 7979384.654341254"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 92588658.75,
            "unit": "ns",
            "range": "± 973198.0887453404"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 543698431.2,
            "unit": "ns",
            "range": "± 163457089.7603852"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 485455831.25,
            "unit": "ns",
            "range": "± 8272882.915879622"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 101883764,
            "unit": "ns",
            "range": "± 1480128.7749337894"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f839116ced0bc3237724312f60017668d3320627",
          "message": "Merge pull request #50 from bielu/dependabot/github_actions/actions/checkout-7\n\nBump actions/checkout from 6 to 7",
          "timestamp": "2026-07-04T17:18:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/f839116ced0bc3237724312f60017668d3320627"
        },
        "date": 1785035346774,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 39330160.5,
            "unit": "ns",
            "range": "± 3184365.588974278"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 39752132.6,
            "unit": "ns",
            "range": "± 8205991.512573073"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 5185869.4,
            "unit": "ns",
            "range": "± 993837.6118477806"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 39608008.8,
            "unit": "ns",
            "range": "± 5544578.095972064"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 39138671.6,
            "unit": "ns",
            "range": "± 8795259.35945179"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 5492761.75,
            "unit": "ns",
            "range": "± 408297.00118612597"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 42793237.2,
            "unit": "ns",
            "range": "± 6223070.388350087"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 39073436.2,
            "unit": "ns",
            "range": "± 6100173.236444454"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 5850187,
            "unit": "ns",
            "range": "± 625203.8537682462"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 31443562.6,
            "unit": "ns",
            "range": "± 4097849.6021703626"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 39199601.25,
            "unit": "ns",
            "range": "± 2258459.5774235697"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 7187466.2,
            "unit": "ns",
            "range": "± 2510858.311704426"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 399794885,
            "unit": "ns",
            "range": "± 17641404.204513382"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 348618054.8,
            "unit": "ns",
            "range": "± 23933101.537095744"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 92660628.2,
            "unit": "ns",
            "range": "± 6308486.955108587"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 586285718.4,
            "unit": "ns",
            "range": "± 165841654.39162552"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 405873349,
            "unit": "ns",
            "range": "± 12847347.778641552"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 102878905.6,
            "unit": "ns",
            "range": "± 5886153.053451023"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 418801375.2,
            "unit": "ns",
            "range": "± 32603927.79627046"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 425947408.4,
            "unit": "ns",
            "range": "± 18495568.23281524"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 101356298.25,
            "unit": "ns",
            "range": "± 1363572.666762911"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 634349266.8,
            "unit": "ns",
            "range": "± 194774693.99785376"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 505305326.7,
            "unit": "ns",
            "range": "± 13767011.836245408"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 115647689.25,
            "unit": "ns",
            "range": "± 3107965.253514414"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f839116ced0bc3237724312f60017668d3320627",
          "message": "Merge pull request #50 from bielu/dependabot/github_actions/actions/checkout-7\n\nBump actions/checkout from 6 to 7",
          "timestamp": "2026-07-04T17:18:24Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/f839116ced0bc3237724312f60017668d3320627"
        },
        "date": 1785640127784,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 15281009.25,
            "unit": "ns",
            "range": "± 589640.6898636802"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 17429263,
            "unit": "ns",
            "range": "± 1156382.5121399062"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2989305,
            "unit": "ns",
            "range": "± 290097.62195164576"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 18584471.7,
            "unit": "ns",
            "range": "± 2319463.589144956"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 17607875,
            "unit": "ns",
            "range": "± 894431.1950439042"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4099178.6,
            "unit": "ns",
            "range": "± 1120351.264944303"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 16639322.3,
            "unit": "ns",
            "range": "± 1011811.5579032985"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 16617890.5,
            "unit": "ns",
            "range": "± 2009739.1459770345"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3241803.1,
            "unit": "ns",
            "range": "± 878233.705001294"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 17586658.75,
            "unit": "ns",
            "range": "± 848072.4897532344"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 30340780.3,
            "unit": "ns",
            "range": "± 6848853.4329472035"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3552932.75,
            "unit": "ns",
            "range": "± 305689.06223740376"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 227185224,
            "unit": "ns",
            "range": "± 11378631.15398133"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 253570175.75,
            "unit": "ns",
            "range": "± 5687296.658407189"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 70890699.6,
            "unit": "ns",
            "range": "± 1961866.1268697209"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 682774865.1,
            "unit": "ns",
            "range": "± 265222172.79059237"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 370740847.3,
            "unit": "ns",
            "range": "± 17156207.64884174"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 77301224.5,
            "unit": "ns",
            "range": "± 2323678.530237061"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 293642131.4,
            "unit": "ns",
            "range": "± 5882279.4924250925"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 347963770,
            "unit": "ns",
            "range": "± 7590673.460821477"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83742205.2,
            "unit": "ns",
            "range": "± 11595084.909372557"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 508842319.2,
            "unit": "ns",
            "range": "± 101613341.2254288"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 500255678.75,
            "unit": "ns",
            "range": "± 2216792.3288835417"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 85167650.75,
            "unit": "ns",
            "range": "± 2439786.091101619"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "75a5d5c415d26d1e643073d9ce474ca23b7a3c5d",
          "message": "Merge pull request #52 from bielu/dependabot/nuget/LightningDB-0.22.0\n\nBump LightningDB from 0.21.0 to 0.22.0",
          "timestamp": "2026-08-08T06:52:54Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/75a5d5c415d26d1e643073d9ce474ca23b7a3c5d"
        },
        "date": 1786243887942,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 106139931.25,
            "unit": "ns",
            "range": "± 79099207.13013598"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 135242382.75,
            "unit": "ns",
            "range": "± 111367463.4562762"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4944964.3,
            "unit": "ns",
            "range": "± 631579.0341886753"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 78347336.25,
            "unit": "ns",
            "range": "± 81458554.77473074"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 181404247.2,
            "unit": "ns",
            "range": "± 141889153.7723947"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 65072709.9,
            "unit": "ns",
            "range": "± 85780690.09621902"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 203065127.2,
            "unit": "ns",
            "range": "± 173310421.17089146"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 40511876.75,
            "unit": "ns",
            "range": "± 7065312.720509139"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4611830.75,
            "unit": "ns",
            "range": "± 627662.8488752939"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 35813196.25,
            "unit": "ns",
            "range": "± 1878556.4918774513"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 55640810.5,
            "unit": "ns",
            "range": "± 3002969.005733104"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 15385769.25,
            "unit": "ns",
            "range": "± 12267882.438736372"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 783719194.75,
            "unit": "ns",
            "range": "± 207027148.41371083"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 1149092314.1,
            "unit": "ns",
            "range": "± 486837603.7980464"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 310150052.25,
            "unit": "ns",
            "range": "± 118330828.43249975"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 3009568160.75,
            "unit": "ns",
            "range": "± 2400117751.1325555"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 826025645,
            "unit": "ns",
            "range": "± 309012337.6404845"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 926251216,
            "unit": "ns",
            "range": "± 481014152.11718905"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 1640777389.7,
            "unit": "ns",
            "range": "± 1055284503.2758487"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 1478958903.9,
            "unit": "ns",
            "range": "± 476008027.4674587"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 218708419,
            "unit": "ns",
            "range": "± 144716073.8139929"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 1724538201.3,
            "unit": "ns",
            "range": "± 743374060.705776"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 1131875726.2,
            "unit": "ns",
            "range": "± 622297726.6227152"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 192873806.75,
            "unit": "ns",
            "range": "± 53355480.37318715"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "75a5d5c415d26d1e643073d9ce474ca23b7a3c5d",
          "message": "Merge pull request #52 from bielu/dependabot/nuget/LightningDB-0.22.0\n\nBump LightningDB from 0.21.0 to 0.22.0",
          "timestamp": "2026-08-08T06:52:54Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/75a5d5c415d26d1e643073d9ce474ca23b7a3c5d"
        },
        "date": 1786849223724,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 23178580.5,
            "unit": "ns",
            "range": "± 883380.9785970037"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21961062.5,
            "unit": "ns",
            "range": "± 607369.2566113851"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3753580,
            "unit": "ns",
            "range": "± 745468.3603856035"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23570128.2,
            "unit": "ns",
            "range": "± 1776190.234018924"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26675188.2,
            "unit": "ns",
            "range": "± 1815161.423606369"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4517736.6,
            "unit": "ns",
            "range": "± 692516.8762931341"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 22027627.5,
            "unit": "ns",
            "range": "± 1237043.0545203348"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23174013,
            "unit": "ns",
            "range": "± 810186.1464786966"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3916549.9,
            "unit": "ns",
            "range": "± 761674.9009983196"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27566536,
            "unit": "ns",
            "range": "± 2010984.5567899074"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25353896,
            "unit": "ns",
            "range": "± 1053267.9106378078"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4041904.1,
            "unit": "ns",
            "range": "± 604159.9609472643"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 240996620,
            "unit": "ns",
            "range": "± 10846738.745837387"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 254839787.8,
            "unit": "ns",
            "range": "± 6464781.703133773"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 75836646.25,
            "unit": "ns",
            "range": "± 5828405.868570146"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 358215016.9,
            "unit": "ns",
            "range": "± 101287979.2747173"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 365147335,
            "unit": "ns",
            "range": "± 6287505.985190511"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 81918747.25,
            "unit": "ns",
            "range": "± 1155312.4639730947"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 292752301.5,
            "unit": "ns",
            "range": "± 8451472.04625848"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 336789661.75,
            "unit": "ns",
            "range": "± 5041326.495587868"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 81784330.5,
            "unit": "ns",
            "range": "± 4672770.458373847"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 518095686.4,
            "unit": "ns",
            "range": "± 99741189.92628673"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 487477936.6,
            "unit": "ns",
            "range": "± 11181241.15488984"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 94569999.6,
            "unit": "ns",
            "range": "± 4752166.2968150955"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "75a5d5c415d26d1e643073d9ce474ca23b7a3c5d",
          "message": "Merge pull request #52 from bielu/dependabot/nuget/LightningDB-0.22.0\n\nBump LightningDB from 0.21.0 to 0.22.0",
          "timestamp": "2026-08-08T06:52:54Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/75a5d5c415d26d1e643073d9ce474ca23b7a3c5d"
        },
        "date": 1787454196249,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 20349673.4,
            "unit": "ns",
            "range": "± 1058195.9981703768"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22323187.4,
            "unit": "ns",
            "range": "± 1350119.7258759313"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3593602.2,
            "unit": "ns",
            "range": "± 762181.2939259923"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23661986.9,
            "unit": "ns",
            "range": "± 2037097.621956616"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24667465.8,
            "unit": "ns",
            "range": "± 1154574.6646504505"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4293497.8,
            "unit": "ns",
            "range": "± 163114.0418471077"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 21372622.9,
            "unit": "ns",
            "range": "± 2067970.971005952"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22180763.8,
            "unit": "ns",
            "range": "± 1241268.7449797888"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3834238,
            "unit": "ns",
            "range": "± 713776.8615673949"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23183810,
            "unit": "ns",
            "range": "± 750954.0218087034"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25885344.8,
            "unit": "ns",
            "range": "± 1848653.3073582782"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4258818.5,
            "unit": "ns",
            "range": "± 350970.4182382517"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 235301609.6,
            "unit": "ns",
            "range": "± 8096653.865477287"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 253208971.75,
            "unit": "ns",
            "range": "± 7458941.658056116"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 70785307.4,
            "unit": "ns",
            "range": "± 1897976.3286693804"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 383085108,
            "unit": "ns",
            "range": "± 90178683.94023724"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 352598719.8,
            "unit": "ns",
            "range": "± 6213846.257565012"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 79581573.25,
            "unit": "ns",
            "range": "± 2857195.9710286325"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 288399960.8,
            "unit": "ns",
            "range": "± 7660944.5118407365"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 342294135.2,
            "unit": "ns",
            "range": "± 13799812.932297422"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83368970.75,
            "unit": "ns",
            "range": "± 1244931.5186071815"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 517686367.2,
            "unit": "ns",
            "range": "± 103897518.50961015"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 485228202,
            "unit": "ns",
            "range": "± 10328170.58741472"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 86924735.5,
            "unit": "ns",
            "range": "± 2503379.1165961395"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "75a5d5c415d26d1e643073d9ce474ca23b7a3c5d",
          "message": "Merge pull request #52 from bielu/dependabot/nuget/LightningDB-0.22.0\n\nBump LightningDB from 0.21.0 to 0.22.0",
          "timestamp": "2026-08-08T06:52:54Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/75a5d5c415d26d1e643073d9ce474ca23b7a3c5d"
        },
        "date": 1788076540406,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 14754389.4,
            "unit": "ns",
            "range": "± 921683.1084685777"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 16812833.8,
            "unit": "ns",
            "range": "± 1010931.0418202124"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3370952,
            "unit": "ns",
            "range": "± 839813.6574952208"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 16316243,
            "unit": "ns",
            "range": "± 742980.2720887009"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 17555809.5,
            "unit": "ns",
            "range": "± 847016.4223789682"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3496806.7,
            "unit": "ns",
            "range": "± 574488.5063521289"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 15596834.75,
            "unit": "ns",
            "range": "± 581445.7581479548"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 17136849.75,
            "unit": "ns",
            "range": "± 1050019.398478706"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3162505.6,
            "unit": "ns",
            "range": "± 946471.8718518792"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 18430530.25,
            "unit": "ns",
            "range": "± 976952.3913880945"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 21639955.5,
            "unit": "ns",
            "range": "± 5105804.680325228"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3802260.6,
            "unit": "ns",
            "range": "± 332010.7481163825"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 227192853.3,
            "unit": "ns",
            "range": "± 12515466.675249835"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 260703800.8,
            "unit": "ns",
            "range": "± 13293515.171424476"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 75465553.1,
            "unit": "ns",
            "range": "± 14188801.898172067"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 341565326.5,
            "unit": "ns",
            "range": "± 91078571.30888452"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 349638827.5,
            "unit": "ns",
            "range": "± 5214179.027303915"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 70413479.25,
            "unit": "ns",
            "range": "± 1173343.3853251357"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 283746098.7,
            "unit": "ns",
            "range": "± 13545051.042271905"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 338907803.5,
            "unit": "ns",
            "range": "± 2326385.9738162537"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 74774985,
            "unit": "ns",
            "range": "± 3603063.371606491"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 496530665.1,
            "unit": "ns",
            "range": "± 108505002.95977727"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 491950307.6,
            "unit": "ns",
            "range": "± 7782985.801093614"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 82900034.25,
            "unit": "ns",
            "range": "± 1301136.0719175057"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "75a5d5c415d26d1e643073d9ce474ca23b7a3c5d",
          "message": "Merge pull request #52 from bielu/dependabot/nuget/LightningDB-0.22.0\n\nBump LightningDB from 0.21.0 to 0.22.0",
          "timestamp": "2026-08-08T06:52:54Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/75a5d5c415d26d1e643073d9ce474ca23b7a3c5d"
        },
        "date": 1788677708588,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 172515881.5,
            "unit": "ns",
            "range": "± 144032512.86256367"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 49982317.75,
            "unit": "ns",
            "range": "± 17395979.62906204"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4517809,
            "unit": "ns",
            "range": "± 269484.95699853083"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 42571536.5,
            "unit": "ns",
            "range": "± 12872245.54496796"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 36174532.75,
            "unit": "ns",
            "range": "± 8336136.586754937"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 6197748.75,
            "unit": "ns",
            "range": "± 4625126.222680946"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 34628303.75,
            "unit": "ns",
            "range": "± 5750276.080112176"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 48203366.5,
            "unit": "ns",
            "range": "± 23450431.037813626"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 6169459.75,
            "unit": "ns",
            "range": "± 1385456.035157227"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 73841529.25,
            "unit": "ns",
            "range": "± 65990695.64371717"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 38915603.75,
            "unit": "ns",
            "range": "± 9955512.6316179"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 9105215,
            "unit": "ns",
            "range": "± 7636503.3977060905"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 461918111.75,
            "unit": "ns",
            "range": "± 127913310.76967679"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 403867274.75,
            "unit": "ns",
            "range": "± 66512779.85803039"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 114413168.5,
            "unit": "ns",
            "range": "± 35035814.10043063"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 502212443.5,
            "unit": "ns",
            "range": "± 180331280.0129555"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 386629480.5,
            "unit": "ns",
            "range": "± 54883107.06273855"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 77084297.5,
            "unit": "ns",
            "range": "± 13806870.892238485"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 625344337.2,
            "unit": "ns",
            "range": "± 395738873.6963147"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 480844045.2,
            "unit": "ns",
            "range": "± 119269711.0094589"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 87498192,
            "unit": "ns",
            "range": "± 2885462.8250349485"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 774175573.7,
            "unit": "ns",
            "range": "± 356454170.18858224"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 685636660.7,
            "unit": "ns",
            "range": "± 333153390.75383955"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 82902910.25,
            "unit": "ns",
            "range": "± 8301475.59116295"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "866b5cd1db6af84bfaf8abe6ba36f2dbe04885ad",
          "message": "Merge pull request #68 from bielu/chore/update-lightningdb-zonetree\n\nUpdate LightningDB to 0.23.0 and ZoneTree to 1.9.7",
          "timestamp": "2026-09-12T12:51:08+01:00",
          "tree_id": "48fb3b90190beacb16ea52ee284fd09a00313127",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/866b5cd1db6af84bfaf8abe6ba36f2dbe04885ad"
        },
        "date": 1789214064759,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 16177894.4,
            "unit": "ns",
            "range": "± 730857.6898797057"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 20016464,
            "unit": "ns",
            "range": "± 4928775.720241133"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3080146.8,
            "unit": "ns",
            "range": "± 799359.0260950958"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 17186361.3,
            "unit": "ns",
            "range": "± 1095121.8956633091"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 17286000.75,
            "unit": "ns",
            "range": "± 480943.2918625473"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3418895,
            "unit": "ns",
            "range": "± 394741.74485161813"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 16081544.1,
            "unit": "ns",
            "range": "± 1519543.3212458275"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 21176087.9,
            "unit": "ns",
            "range": "± 6482211.976653749"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3222165.1,
            "unit": "ns",
            "range": "± 876125.7499085391"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22896868,
            "unit": "ns",
            "range": "± 7827211.57014805"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 28816783.1,
            "unit": "ns",
            "range": "± 6424560.2033055"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3832023.6,
            "unit": "ns",
            "range": "± 489089.32175605715"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 221623304.4,
            "unit": "ns",
            "range": "± 13502083.419239206"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 256662133.7,
            "unit": "ns",
            "range": "± 1262422.1031403085"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 68599603.5,
            "unit": "ns",
            "range": "± 4394279.998352745"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 344566081.8,
            "unit": "ns",
            "range": "± 121880880.85163377"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 367144362.8,
            "unit": "ns",
            "range": "± 13342670.732382093"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 79392847,
            "unit": "ns",
            "range": "± 6286324.900079484"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 278484675.1,
            "unit": "ns",
            "range": "± 15473024.698729053"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 337176533.6,
            "unit": "ns",
            "range": "± 4619334.531966082"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 76556217.5,
            "unit": "ns",
            "range": "± 1499985.7273834308"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 472440771.5,
            "unit": "ns",
            "range": "± 125495922.17804578"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 494377557.25,
            "unit": "ns",
            "range": "± 5921863.740884755"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 85391575.75,
            "unit": "ns",
            "range": "± 3867439.279960611"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "370a3774991ee9bf491ce56b007556253d4a31b9",
          "message": "Merge pull request #70 from bielu/chore/package-metadata-and-symbols\n\nComplete package metadata, ship XML docs and symbols before 1.0",
          "timestamp": "2026-09-12T13:11:25+01:00",
          "tree_id": "b368db7d43e6f3455dc8899d89e62b20f430de39",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/370a3774991ee9bf491ce56b007556253d4a31b9"
        },
        "date": 1789215280876,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 16335266.7,
            "unit": "ns",
            "range": "± 1219970.1809303374"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 16757997.25,
            "unit": "ns",
            "range": "± 983935.3792485137"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3116126.4,
            "unit": "ns",
            "range": "± 692395.6662482081"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 17228325,
            "unit": "ns",
            "range": "± 785296.8212300366"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21522757.6,
            "unit": "ns",
            "range": "± 5802371.357012863"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3178768.5,
            "unit": "ns",
            "range": "± 180206.12310259236"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 16774980.2,
            "unit": "ns",
            "range": "± 1210835.4236475327"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22344035.8,
            "unit": "ns",
            "range": "± 8705508.974024678"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2437337.25,
            "unit": "ns",
            "range": "± 53136.785778937236"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 17091449.2,
            "unit": "ns",
            "range": "± 1607451.7583895638"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 30807847.4,
            "unit": "ns",
            "range": "± 5226015.317020206"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3800707.4,
            "unit": "ns",
            "range": "± 517923.30476364936"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 226135358.4,
            "unit": "ns",
            "range": "± 7604662.297878277"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 249047508.2,
            "unit": "ns",
            "range": "± 7892171.087087582"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 67371515.25,
            "unit": "ns",
            "range": "± 1339944.8562813757"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 359888330.2,
            "unit": "ns",
            "range": "± 96474673.19011272"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 369125031.2,
            "unit": "ns",
            "range": "± 15904503.608392363"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76661595.75,
            "unit": "ns",
            "range": "± 3206514.7469381117"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 276116134.1,
            "unit": "ns",
            "range": "± 14142032.702937078"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 341887263.1,
            "unit": "ns",
            "range": "± 1145397.7907780772"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 72924587.75,
            "unit": "ns",
            "range": "± 1798321.7766757566"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 448240385.2,
            "unit": "ns",
            "range": "± 117201629.28063852"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 477452973,
            "unit": "ns",
            "range": "± 1971085.6612169344"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 80384270,
            "unit": "ns",
            "range": "± 1364933.8235111132"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e3da3e517c06524fa70517a8f53cb3cb97b80238",
          "message": "Merge pull request #72 from bielu/changeset-release/main\n\nchore: version packages",
          "timestamp": "2026-09-12T12:28:16Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/e3da3e517c06524fa70517a8f53cb3cb97b80238"
        },
        "date": 1789283623684,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 22396031.2,
            "unit": "ns",
            "range": "± 1315778.9189870385"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26044241.75,
            "unit": "ns",
            "range": "± 2114174.9857791453"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4149863.3,
            "unit": "ns",
            "range": "± 676869.205340441"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26643692,
            "unit": "ns",
            "range": "± 1660191.008847978"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 28789937,
            "unit": "ns",
            "range": "± 7014241.539820824"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4109570.5,
            "unit": "ns",
            "range": "± 482041.48776289646"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 26553444.75,
            "unit": "ns",
            "range": "± 694494.7789155198"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24178153.5,
            "unit": "ns",
            "range": "± 339945.3562701904"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4246045.75,
            "unit": "ns",
            "range": "± 853434.0915475449"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27213832.75,
            "unit": "ns",
            "range": "± 1268812.4813854818"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 26776766.3,
            "unit": "ns",
            "range": "± 1689190.9146815527"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4467327.5,
            "unit": "ns",
            "range": "± 566578.4552636995"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 294549723.25,
            "unit": "ns",
            "range": "± 30481775.145844687"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 281968962.1,
            "unit": "ns",
            "range": "± 15565399.869148375"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 77599150.5,
            "unit": "ns",
            "range": "± 1854723.6786445216"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 448735248.8,
            "unit": "ns",
            "range": "± 104086862.70125145"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 361316432,
            "unit": "ns",
            "range": "± 5087617.382064221"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 82801310.5,
            "unit": "ns",
            "range": "± 1993984.9880251521"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 296312324.75,
            "unit": "ns",
            "range": "± 6865294.953475408"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 342550406.6,
            "unit": "ns",
            "range": "± 12206392.811768094"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 93404214.6,
            "unit": "ns",
            "range": "± 7206029.15768482"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 534457980.4,
            "unit": "ns",
            "range": "± 109950879.18717073"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 483193846.4,
            "unit": "ns",
            "range": "± 9418861.168765936"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 99383643.25,
            "unit": "ns",
            "range": "± 8942747.491666768"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e3da3e517c06524fa70517a8f53cb3cb97b80238",
          "message": "Merge pull request #72 from bielu/changeset-release/main\n\nchore: version packages",
          "timestamp": "2026-09-12T12:28:16Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/e3da3e517c06524fa70517a8f53cb3cb97b80238"
        },
        "date": 1789889401886,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 21364961.3,
            "unit": "ns",
            "range": "± 1517847.1712617183"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21116124.75,
            "unit": "ns",
            "range": "± 395793.00549771806"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3870973.2,
            "unit": "ns",
            "range": "± 1112747.2301047079"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25365022.25,
            "unit": "ns",
            "range": "± 2742364.1102036247"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23375015,
            "unit": "ns",
            "range": "± 852000.1659675112"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3966813.6,
            "unit": "ns",
            "range": "± 854443.2062781001"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 22781699.6,
            "unit": "ns",
            "range": "± 2319777.5297895055"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23711335.6,
            "unit": "ns",
            "range": "± 1737374.3778189546"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3792683.5,
            "unit": "ns",
            "range": "± 899072.0251061646"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24579388.25,
            "unit": "ns",
            "range": "± 949542.0955665507"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24507991,
            "unit": "ns",
            "range": "± 552068.6654629114"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4677493.8,
            "unit": "ns",
            "range": "± 502165.532565906"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 245763184.75,
            "unit": "ns",
            "range": "± 1808584.5526949842"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 258062862.75,
            "unit": "ns",
            "range": "± 3342440.2042454327"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 77228531.5,
            "unit": "ns",
            "range": "± 4566767.302145542"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 392835728,
            "unit": "ns",
            "range": "± 129109927.46456794"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 362641537.75,
            "unit": "ns",
            "range": "± 5715303.377628253"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 84237121.25,
            "unit": "ns",
            "range": "± 1941439.4168695856"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 295314878.1,
            "unit": "ns",
            "range": "± 6949804.721031792"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 342405075.6,
            "unit": "ns",
            "range": "± 10676599.673666274"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 88328076,
            "unit": "ns",
            "range": "± 845854.7740445755"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 480120554.2,
            "unit": "ns",
            "range": "± 125816858.34927022"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 481995577,
            "unit": "ns",
            "range": "± 5669800.790447051"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 100880171.8,
            "unit": "ns",
            "range": "± 4186089.9261386753"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e3da3e517c06524fa70517a8f53cb3cb97b80238",
          "message": "Merge pull request #72 from bielu/changeset-release/main\n\nchore: version packages",
          "timestamp": "2026-09-12T12:28:16Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/e3da3e517c06524fa70517a8f53cb3cb97b80238"
        },
        "date": 1790494747550,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 22695838.6,
            "unit": "ns",
            "range": "± 2672997.312327736"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25243128.4,
            "unit": "ns",
            "range": "± 2175684.162249268"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4111228.75,
            "unit": "ns",
            "range": "± 203264.72440699098"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24036600,
            "unit": "ns",
            "range": "± 836531.5705283732"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26072112.6,
            "unit": "ns",
            "range": "± 1138001.2650875219"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4349096.6,
            "unit": "ns",
            "range": "± 716130.0459799882"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 23841122.9,
            "unit": "ns",
            "range": "± 788491.1581801663"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24280764.4,
            "unit": "ns",
            "range": "± 1899514.6722184853"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4215767.3,
            "unit": "ns",
            "range": "± 766596.8373745746"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27222577.6,
            "unit": "ns",
            "range": "± 1132768.7276778081"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24810216.25,
            "unit": "ns",
            "range": "± 1140356.7180826578"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4792815.1,
            "unit": "ns",
            "range": "± 512337.39587043616"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 240771343.6,
            "unit": "ns",
            "range": "± 8863492.658478728"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 264714876.6,
            "unit": "ns",
            "range": "± 8472997.621805923"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 77244851.75,
            "unit": "ns",
            "range": "± 2776928.7742097834"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 376411123.3,
            "unit": "ns",
            "range": "± 114737129.28457339"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 369048662,
            "unit": "ns",
            "range": "± 13848097.300325539"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 85711047.4,
            "unit": "ns",
            "range": "± 6367742.068532243"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 290907810.6,
            "unit": "ns",
            "range": "± 10952800.115870636"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 342966704.5,
            "unit": "ns",
            "range": "± 22602174.22029954"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 86962973.5,
            "unit": "ns",
            "range": "± 1214854.691311544"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 514485001.2,
            "unit": "ns",
            "range": "± 105862463.73467414"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 488348884.3,
            "unit": "ns",
            "range": "± 7591491.164283747"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 98321862.75,
            "unit": "ns",
            "range": "± 1531006.284731358"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e3da3e517c06524fa70517a8f53cb3cb97b80238",
          "message": "Merge pull request #72 from bielu/changeset-release/main\n\nchore: version packages",
          "timestamp": "2026-09-12T12:28:16Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/e3da3e517c06524fa70517a8f53cb3cb97b80238"
        },
        "date": 1791100175408,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 24515666.8,
            "unit": "ns",
            "range": "± 2969786.4600105"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23717387.3,
            "unit": "ns",
            "range": "± 2793591.0191048365"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 4002285.6,
            "unit": "ns",
            "range": "± 909009.7260993966"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24231999.6,
            "unit": "ns",
            "range": "± 2785080.2829934363"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 27122576.8,
            "unit": "ns",
            "range": "± 1554401.6769674434"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 5525593.8,
            "unit": "ns",
            "range": "± 1799204.0382476635"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 24269419.25,
            "unit": "ns",
            "range": "± 1198420.3425791734"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27903561.1,
            "unit": "ns",
            "range": "± 3288831.2618605564"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4228670.4,
            "unit": "ns",
            "range": "± 752277.5146179766"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 30422549.5,
            "unit": "ns",
            "range": "± 1765504.2291633005"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 28649700.5,
            "unit": "ns",
            "range": "± 3152328.0545415427"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 4312844.9,
            "unit": "ns",
            "range": "± 371101.0697226565"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 245457512.5,
            "unit": "ns",
            "range": "± 6217003.906840121"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 257155957.25,
            "unit": "ns",
            "range": "± 9008000.54713658"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 78477886.25,
            "unit": "ns",
            "range": "± 3427805.4512845753"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 433725740.4,
            "unit": "ns",
            "range": "± 90206617.33348322"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 359884994.2,
            "unit": "ns",
            "range": "± 9451685.66469554"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 85464545.5,
            "unit": "ns",
            "range": "± 1992595.3236343968"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 287852196.5,
            "unit": "ns",
            "range": "± 17115019.930093348"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 342259799.2,
            "unit": "ns",
            "range": "± 11826561.408386724"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 89558977.5,
            "unit": "ns",
            "range": "± 3362548.740464491"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 504459665.4,
            "unit": "ns",
            "range": "± 96756599.99451596"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 492530928.6,
            "unit": "ns",
            "range": "± 8242360.482057267"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 101040208.1,
            "unit": "ns",
            "range": "± 7246807.459684527"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e3da3e517c06524fa70517a8f53cb3cb97b80238",
          "message": "Merge pull request #72 from bielu/changeset-release/main\n\nchore: version packages",
          "timestamp": "2026-09-12T12:28:16Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/e3da3e517c06524fa70517a8f53cb3cb97b80238"
        },
        "date": 1791706833002,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 17724576.1,
            "unit": "ns",
            "range": "± 427677.5754166917"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 18170293.9,
            "unit": "ns",
            "range": "± 204754.45513663432"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2488144.4,
            "unit": "ns",
            "range": "± 441183.3577315672"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 18353186.2,
            "unit": "ns",
            "range": "± 279309.45746913046"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 18746522.75,
            "unit": "ns",
            "range": "± 247703.11689786357"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2729512.5,
            "unit": "ns",
            "range": "± 151691.1458908089"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 17853167.5,
            "unit": "ns",
            "range": "± 370820.9951243322"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 18005569.9,
            "unit": "ns",
            "range": "± 291351.75181265"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2504299.3,
            "unit": "ns",
            "range": "± 443294.9047504381"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 18547174.3,
            "unit": "ns",
            "range": "± 197813.71959548205"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 18964548.8,
            "unit": "ns",
            "range": "± 227305.8677535624"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2518030.75,
            "unit": "ns",
            "range": "± 84094.32281422649"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 183071836.4,
            "unit": "ns",
            "range": "± 10912940.24643768"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 193839333.4,
            "unit": "ns",
            "range": "± 13042409.31150243"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 41922143.5,
            "unit": "ns",
            "range": "± 747829.4149710882"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 196199279.5,
            "unit": "ns",
            "range": "± 12034552.891119152"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 213997329.75,
            "unit": "ns",
            "range": "± 12107856.890032971"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 48970122.75,
            "unit": "ns",
            "range": "± 655310.685549165"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 189113432.4,
            "unit": "ns",
            "range": "± 10945348.56633478"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 198489042.6,
            "unit": "ns",
            "range": "± 9484198.796309803"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 46556010.25,
            "unit": "ns",
            "range": "± 1266316.3321441119"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 497222823.5,
            "unit": "ns",
            "range": "± 80637841.97114475"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 409670899,
            "unit": "ns",
            "range": "± 10977937.63681166"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 49871680.75,
            "unit": "ns",
            "range": "± 1468072.36915246"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e3da3e517c06524fa70517a8f53cb3cb97b80238",
          "message": "Merge pull request #72 from bielu/changeset-release/main\n\nchore: version packages",
          "timestamp": "2026-09-12T12:28:16Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/e3da3e517c06524fa70517a8f53cb3cb97b80238"
        },
        "date": 1792306823651,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 15099101.25,
            "unit": "ns",
            "range": "± 812282.8912090397"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 14839222.1,
            "unit": "ns",
            "range": "± 737881.752901371"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2511638.5,
            "unit": "ns",
            "range": "± 564946.6884720186"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 16326787.5,
            "unit": "ns",
            "range": "± 471516.28917143465"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 15762645,
            "unit": "ns",
            "range": "± 196977.01125935145"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2445026.25,
            "unit": "ns",
            "range": "± 225245.91902240983"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 16344373.75,
            "unit": "ns",
            "range": "± 929446.3357667563"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 15064937.25,
            "unit": "ns",
            "range": "± 456083.313447134"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2225448,
            "unit": "ns",
            "range": "± 189138.7944500017"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 16175097.25,
            "unit": "ns",
            "range": "± 263225.51931677014"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 15963302,
            "unit": "ns",
            "range": "± 99077.3114660129"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2794827.25,
            "unit": "ns",
            "range": "± 352257.4593261535"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 153259904.8,
            "unit": "ns",
            "range": "± 5648583.68993739"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 177164487.2,
            "unit": "ns",
            "range": "± 28893719.697005328"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 67793737.8,
            "unit": "ns",
            "range": "± 22212730.275210682"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 269106491.6,
            "unit": "ns",
            "range": "± 67551414.83169779"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 266985117.5,
            "unit": "ns",
            "range": "± 20839500.11206815"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 60050238.75,
            "unit": "ns",
            "range": "± 2253416.364394942"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 194840382.2,
            "unit": "ns",
            "range": "± 26019925.999784354"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 207274455.7,
            "unit": "ns",
            "range": "± 21333710.832529776"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 59338696.75,
            "unit": "ns",
            "range": "± 4782548.280365213"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 438821628,
            "unit": "ns",
            "range": "± 116623127.41826382"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 453970987,
            "unit": "ns",
            "range": "± 13148647.900458472"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 69288479.7,
            "unit": "ns",
            "range": "± 10601641.275809783"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "b057bdbc32332fab5002208e9a1d482158227323",
          "message": "Merge pull request #80 from bielu/feat/nuget-trusted-publishing\n\nBump workflow templates pin for NuGet trusted publishing",
          "timestamp": "2026-10-20T18:42:23Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/b057bdbc32332fab5002208e9a1d482158227323"
        },
        "date": 1792912725393,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 503175.75,
            "unit": "ns",
            "range": "± 25331.516395918083"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 871660.1,
            "unit": "ns",
            "range": "± 227874.6475110823"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 953224.25,
            "unit": "ns",
            "range": "± 269147.54166612163"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1064977.3,
            "unit": "ns",
            "range": "± 138159.64587280905"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1095506,
            "unit": "ns",
            "range": "± 247910.01479669998"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1324872.75,
            "unit": "ns",
            "range": "± 89136.77020315465"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 658774.6,
            "unit": "ns",
            "range": "± 154855.51452822078"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 922763.1,
            "unit": "ns",
            "range": "± 239972.48441706813"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 968783.25,
            "unit": "ns",
            "range": "± 144154.61649533347"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1015373.75,
            "unit": "ns",
            "range": "± 95110.74677930285"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1158130.9,
            "unit": "ns",
            "range": "± 277947.6374756583"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1324134.25,
            "unit": "ns",
            "range": "± 148566.35542718502"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 4654383.25,
            "unit": "ns",
            "range": "± 508353.9401685765"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 5975192.75,
            "unit": "ns",
            "range": "± 204958.34519787185"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 48250976,
            "unit": "ns",
            "range": "± 359568.12311438285"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 8392434,
            "unit": "ns",
            "range": "± 1308884.1727400227"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 7428493.25,
            "unit": "ns",
            "range": "± 171227.9212227083"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 55716741.25,
            "unit": "ns",
            "range": "± 1767789.0515259213"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 5622613.25,
            "unit": "ns",
            "range": "± 615771.5638651372"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 8237457,
            "unit": "ns",
            "range": "± 1437625.4169878536"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 56361992.75,
            "unit": "ns",
            "range": "± 350789.21669608087"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 10066678.3,
            "unit": "ns",
            "range": "± 1248060.1184374895"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 10711201.3,
            "unit": "ns",
            "range": "± 2350931.621950264"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 65229852.75,
            "unit": "ns",
            "range": "± 1917439.6007308592"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "95f9bb09b1f01266d89bfb401c2bd2dd51f22f3e",
          "message": "Merge pull request #83 from bielu/fix/message-vestigial-bytes\n\nfix: mark vestigial Message bytes API obsolete",
          "timestamp": "2026-10-26T07:55:47Z",
          "tree_id": "e86428083f8710525641f4df79080d6bfce11f9b",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/95f9bb09b1f01266d89bfb401c2bd2dd51f22f3e"
        },
        "date": 1793001498297,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 739644.25,
            "unit": "ns",
            "range": "± 11927.766300387791"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1276474.5,
            "unit": "ns",
            "range": "± 293266.5874174895"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1344524,
            "unit": "ns",
            "range": "± 720207.3833726645"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1518597.8,
            "unit": "ns",
            "range": "± 237291.03130902356"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1622388,
            "unit": "ns",
            "range": "± 315600.67683149857"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1447982.5,
            "unit": "ns",
            "range": "± 250621.6742994641"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 778863,
            "unit": "ns",
            "range": "± 10764.831845721821"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 991941.25,
            "unit": "ns",
            "range": "± 84903.38283160454"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 879407.75,
            "unit": "ns",
            "range": "± 30768.95276492198"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1398172.75,
            "unit": "ns",
            "range": "± 174490.61482760805"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1531995.8,
            "unit": "ns",
            "range": "± 349977.8177873563"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1177431.75,
            "unit": "ns",
            "range": "± 108750.46454268598"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 7088407.75,
            "unit": "ns",
            "range": "± 46030.93926462215"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 8717913.25,
            "unit": "ns",
            "range": "± 78930.37932834649"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 48892521.75,
            "unit": "ns",
            "range": "± 189246.2740159411"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 12267734.5,
            "unit": "ns",
            "range": "± 946834.7375211086"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 11241332.5,
            "unit": "ns",
            "range": "± 119865.30328386665"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 56680777,
            "unit": "ns",
            "range": "± 2571774.9259763514"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 9644322.4,
            "unit": "ns",
            "range": "± 2505677.5781951277"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 11489210.1,
            "unit": "ns",
            "range": "± 2024124.5521604642"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 53370237.25,
            "unit": "ns",
            "range": "± 496260.1740111565"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 14876447.5,
            "unit": "ns",
            "range": "± 1890947.7997300718"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 13462092.5,
            "unit": "ns",
            "range": "± 834264.2578348102"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 63484499.75,
            "unit": "ns",
            "range": "± 6907336.918259519"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "31113b7dac20a8b0bb6d72d672fdd9bb1a1b6cb0",
          "message": "Merge pull request #84 from bielu/chore/code-quality-cleanups\n\nchore: drop unused EnsureDeadLetterQueues parameter, fix benchmark XML doc",
          "timestamp": "2026-10-26T07:56:19Z",
          "tree_id": "5241b942b42c9a137e19c15b2a83555b7e9258c6",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/31113b7dac20a8b0bb6d72d672fdd9bb1a1b6cb0"
        },
        "date": 1793001529433,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 880185.4,
            "unit": "ns",
            "range": "± 221133.52545193143"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1214804.2,
            "unit": "ns",
            "range": "± 228674.08334505247"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1284612,
            "unit": "ns",
            "range": "± 715706.9531016168"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1536418.2,
            "unit": "ns",
            "range": "± 290803.3688417313"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1185194.25,
            "unit": "ns",
            "range": "± 95984.69231905333"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1255410.75,
            "unit": "ns",
            "range": "± 233719.5174439867"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 948741.5,
            "unit": "ns",
            "range": "± 228101.10725947825"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1249207,
            "unit": "ns",
            "range": "± 246791.66532725532"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 904027.75,
            "unit": "ns",
            "range": "± 54193.481996607916"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1606859.8,
            "unit": "ns",
            "range": "± 286959.9776226643"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1377812.7,
            "unit": "ns",
            "range": "± 254357.3104133239"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1267553.25,
            "unit": "ns",
            "range": "± 124760.78791932183"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 7466685.75,
            "unit": "ns",
            "range": "± 401021.0022790785"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 10380598.8,
            "unit": "ns",
            "range": "± 1529251.2713603347"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 49378005.25,
            "unit": "ns",
            "range": "± 358454.45014708635"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 11581309.8,
            "unit": "ns",
            "range": "± 1752329.6331100778"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 10946771.75,
            "unit": "ns",
            "range": "± 101727.08813413465"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 55309357.25,
            "unit": "ns",
            "range": "± 3226670.0134975454"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 9367276,
            "unit": "ns",
            "range": "± 1701381.8716710836"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 11385309.2,
            "unit": "ns",
            "range": "± 1917433.7708935868"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 55294090.75,
            "unit": "ns",
            "range": "± 479485.46271141875"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 13066725.8,
            "unit": "ns",
            "range": "± 1433143.8925134838"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 13304955,
            "unit": "ns",
            "range": "± 698792.073542147"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 65379413.75,
            "unit": "ns",
            "range": "± 4821776.338216057"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "29dfd09977a2441810679689b2c5a45875f5411d",
          "message": "Merge pull request #85 from bielu/feat/public-api-tracking\n\nbuild: track public API with PublicApiAnalyzers",
          "timestamp": "2026-10-26T07:58:18Z",
          "tree_id": "7f9f7392e8519e40ba41add80f89a76bc92e3cbf",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/29dfd09977a2441810679689b2c5a45875f5411d"
        },
        "date": 1793001648654,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 738146.9,
            "unit": "ns",
            "range": "± 227972.3974021855"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1185662.5,
            "unit": "ns",
            "range": "± 242292.52156432727"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1092104.75,
            "unit": "ns",
            "range": "± 301172.2957681367"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1307143,
            "unit": "ns",
            "range": "± 85936.93251448995"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1170257.8,
            "unit": "ns",
            "range": "± 294485.7487081506"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1657559.6,
            "unit": "ns",
            "range": "± 612965.6403855766"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 843974.8,
            "unit": "ns",
            "range": "± 176334.31666212904"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1046978,
            "unit": "ns",
            "range": "± 259095.53070151558"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1021029.25,
            "unit": "ns",
            "range": "± 67216.97018052808"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1474875.1,
            "unit": "ns",
            "range": "± 290956.8329302476"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1267508.9,
            "unit": "ns",
            "range": "± 342790.86148087436"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1715853.2,
            "unit": "ns",
            "range": "± 594820.4224265505"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 5199142,
            "unit": "ns",
            "range": "± 176394.0990783611"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 7684976.5,
            "unit": "ns",
            "range": "± 1868382.4161930822"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 47136368.75,
            "unit": "ns",
            "range": "± 1403339.9765011505"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 11851960.9,
            "unit": "ns",
            "range": "± 2839618.509494066"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 9587665.5,
            "unit": "ns",
            "range": "± 2490663.971464738"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 52098213.25,
            "unit": "ns",
            "range": "± 2543345.257458947"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 7149831.1,
            "unit": "ns",
            "range": "± 1141357.710639307"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 7133768,
            "unit": "ns",
            "range": "± 176981.88418215766"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 54457288.25,
            "unit": "ns",
            "range": "± 1041044.3890594916"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 10839411.6,
            "unit": "ns",
            "range": "± 2860055.300338579"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 9265261,
            "unit": "ns",
            "range": "± 279614.59265329246"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 68289377.1,
            "unit": "ns",
            "range": "± 7920967.352410834"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "289b7533a7bdcadb90f54ad92ffa950920dacdee",
          "message": "Merge pull request #89 from bielu/fix/message-ctor-param-docs\n\ndocs: document every Message constructor parameter (fixes CS1573 from #83)",
          "timestamp": "2026-10-27T12:56:03Z",
          "tree_id": "c5ac19a5056f498752f2420787cb72c3281ad43a",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/289b7533a7bdcadb90f54ad92ffa950920dacdee"
        },
        "date": 1793105911279,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 485168.75,
            "unit": "ns",
            "range": "± 119837.49895135773"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 822857.5,
            "unit": "ns",
            "range": "± 159001.3867974113"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1396649.6,
            "unit": "ns",
            "range": "± 592271.7296695834"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 932791.6,
            "unit": "ns",
            "range": "± 227953.94339931916"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 939813.9,
            "unit": "ns",
            "range": "± 184099.78579237947"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1409343.2,
            "unit": "ns",
            "range": "± 322550.79823060427"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 605781.7,
            "unit": "ns",
            "range": "± 180218.04760400666"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 897972.8,
            "unit": "ns",
            "range": "± 182206.48957487766"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 766216.5,
            "unit": "ns",
            "range": "± 48059.4647008613"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1050071.8,
            "unit": "ns",
            "range": "± 326590.6869549406"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1020035,
            "unit": "ns",
            "range": "± 241501.54502404327"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1201246.75,
            "unit": "ns",
            "range": "± 275261.8795672889"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 4998409.4,
            "unit": "ns",
            "range": "± 998271.5281191284"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 6405024.2,
            "unit": "ns",
            "range": "± 1371848.588293074"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 41175394.25,
            "unit": "ns",
            "range": "± 203884.32007125183"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 7853239.6,
            "unit": "ns",
            "range": "± 1338014.7245065353"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 6468919,
            "unit": "ns",
            "range": "± 150218.71797926293"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 47363335.75,
            "unit": "ns",
            "range": "± 4979429.512630831"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 5594912.8,
            "unit": "ns",
            "range": "± 1032261.4009487616"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 6062826.5,
            "unit": "ns",
            "range": "± 109962.07654762921"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 90231803,
            "unit": "ns",
            "range": "± 56978499.52323421"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 8973253.2,
            "unit": "ns",
            "range": "± 1228202.6681283915"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 9480691.6,
            "unit": "ns",
            "range": "± 1999915.5097495494"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 55686710.2,
            "unit": "ns",
            "range": "± 5216949.073988522"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "73bcbe30be718a6ec19b60ab0ae4db6c53a3d13e",
          "message": "Merge pull request #87 from bielu/ci/benchmark-compare-script\n\nci: actually compare PR benchmarks against base (fix #86)",
          "timestamp": "2026-10-27T12:56:14Z",
          "tree_id": "42204eb9d9fb2bb4f35f5bcb6ac8622f884946d2",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/73bcbe30be718a6ec19b60ab0ae4db6c53a3d13e"
        },
        "date": 1793106077748,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 722553.7307692308,
            "unit": "ns",
            "range": "± 11894.155344494806"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1115989.5,
            "unit": "ns",
            "range": "± 274217.9606345497"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 649987.3333333334,
            "unit": "ns",
            "range": "± 16530.757194522044"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1254044.8461538462,
            "unit": "ns",
            "range": "± 112229.15242844746"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1132363.9285714286,
            "unit": "ns",
            "range": "± 23982.708522421493"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1113711.7142857143,
            "unit": "ns",
            "range": "± 171847.00835623822"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 789955.1538461539,
            "unit": "ns",
            "range": "± 14756.599370260039"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 966279.2692307692,
            "unit": "ns",
            "range": "± 39723.83701077949"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 873658.8,
            "unit": "ns",
            "range": "± 269943.5228734231"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1290327.642857143,
            "unit": "ns",
            "range": "± 93281.6804931808"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1243152.7142857143,
            "unit": "ns",
            "range": "± 57471.87725973671"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1273688.9666666666,
            "unit": "ns",
            "range": "± 253136.36827547173"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 7164178.583333333,
            "unit": "ns",
            "range": "± 75247.33838296008"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 8587593.5,
            "unit": "ns",
            "range": "± 77640.53103781126"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 50134560.85714286,
            "unit": "ns",
            "range": "± 750671.4072416318"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 11882825.57142857,
            "unit": "ns",
            "range": "± 1528139.8706155398"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 11265772.857142856,
            "unit": "ns",
            "range": "± 328918.8656466602"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 56007557.666666664,
            "unit": "ns",
            "range": "± 3236722.894434821"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 8052721.857142857,
            "unit": "ns",
            "range": "± 354202.46806547005"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 10113272.07142857,
            "unit": "ns",
            "range": "± 152130.7904466337"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 57139047.9,
            "unit": "ns",
            "range": "± 1739023.3422218345"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 14340624,
            "unit": "ns",
            "range": "± 637959.0611349342"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 13059688.384615384,
            "unit": "ns",
            "range": "± 145835.57116637586"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 63237244.333333336,
            "unit": "ns",
            "range": "± 3443496.5834641033"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "3c5f164139abd4e05d990df106bceb4bf5c0159e",
          "message": "Merge pull request #90 from bielu/deps/zonetree-2.0\n\ndeps!: upgrade ZoneTree to 2.0.5 and LightningDB to 0.23.1",
          "timestamp": "2026-10-29T06:52:02Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/3c5f164139abd4e05d990df106bceb4bf5c0159e"
        },
        "date": 1793522967625,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 22765917.92857143,
            "unit": "ns",
            "range": "± 2626598.576023714"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21824681.8,
            "unit": "ns",
            "range": "± 1028713.5220159483"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3067500,
            "unit": "ns",
            "range": "± 465492.3976222843"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24269673.9,
            "unit": "ns",
            "range": "± 1650231.5104896126"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25198898.933333334,
            "unit": "ns",
            "range": "± 2641771.4151555165"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3569527.933333333,
            "unit": "ns",
            "range": "± 496789.61560510367"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 22304120.8,
            "unit": "ns",
            "range": "± 1809518.5281239555"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 21551666.75,
            "unit": "ns",
            "range": "± 841726.4713425318"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3033872.1428571427,
            "unit": "ns",
            "range": "± 375240.2490620268"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 26607273.333333332,
            "unit": "ns",
            "range": "± 4226965.039956745"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 26135791.85714286,
            "unit": "ns",
            "range": "± 1600289.004466374"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3733853.3076923075,
            "unit": "ns",
            "range": "± 453194.405362898"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 242390907.42857143,
            "unit": "ns",
            "range": "± 9861956.20511701"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 257370129.85714287,
            "unit": "ns",
            "range": "± 6015025.035644809"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 75467334.23076923,
            "unit": "ns",
            "range": "± 2471575.125700517"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 377015688.1333333,
            "unit": "ns",
            "range": "± 82421675.07513522"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 363864784.53333336,
            "unit": "ns",
            "range": "± 12525950.956823295"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 87534332.3,
            "unit": "ns",
            "range": "± 6092486.452099706"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 295395051.6333333,
            "unit": "ns",
            "range": "± 6465745.465448842"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 339520026.7,
            "unit": "ns",
            "range": "± 11174454.449768629"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83534730.73333333,
            "unit": "ns",
            "range": "± 2125534.4982496407"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 532935935.56666666,
            "unit": "ns",
            "range": "± 126847828.02499129"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 486726560.8,
            "unit": "ns",
            "range": "± 9259653.406906879"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 92749699.8076923,
            "unit": "ns",
            "range": "± 3190225.656628576"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "3c5f164139abd4e05d990df106bceb4bf5c0159e",
          "message": "Merge pull request #90 from bielu/deps/zonetree-2.0\n\ndeps!: upgrade ZoneTree to 2.0.5 and LightningDB to 0.23.1",
          "timestamp": "2026-10-29T06:52:02Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/3c5f164139abd4e05d990df106bceb4bf5c0159e"
        },
        "date": 1794127394696,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 23571507.2,
            "unit": "ns",
            "range": "± 2996878.6867016014"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22370855.1,
            "unit": "ns",
            "range": "± 1770056.8916516213"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2966496,
            "unit": "ns",
            "range": "± 500265.3428737308"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24541007.266666666,
            "unit": "ns",
            "range": "± 2324781.5353185483"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 25305449,
            "unit": "ns",
            "range": "± 2448790.486038829"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3513705.153846154,
            "unit": "ns",
            "range": "± 351081.69039860374"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 24408197.866666667,
            "unit": "ns",
            "range": "± 3180498.6876972583"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 23220023.083333332,
            "unit": "ns",
            "range": "± 1306485.0886863966"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2983145.769230769,
            "unit": "ns",
            "range": "± 212961.35878767376"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24295914.14285714,
            "unit": "ns",
            "range": "± 2501963.5592356673"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 27605112.5,
            "unit": "ns",
            "range": "± 3138941.6440974176"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3917750,
            "unit": "ns",
            "range": "± 373362.10970339057"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 246820353.13333333,
            "unit": "ns",
            "range": "± 11767613.644163657"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 256773345.5,
            "unit": "ns",
            "range": "± 5646809.1593256965"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 78837520.96153846,
            "unit": "ns",
            "range": "± 2520243.097498355"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 343888944.3333333,
            "unit": "ns",
            "range": "± 43940671.63688498"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 356526034.53333336,
            "unit": "ns",
            "range": "± 9093968.609117055"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 83388180.8,
            "unit": "ns",
            "range": "± 5282508.132801964"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 294037224.5,
            "unit": "ns",
            "range": "± 4803935.975099357"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 335343781.03846157,
            "unit": "ns",
            "range": "± 4415334.961452559"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 86387990.36666666,
            "unit": "ns",
            "range": "± 3511535.4923804826"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 440016017.73333335,
            "unit": "ns",
            "range": "± 128855694.10310757"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 493361712,
            "unit": "ns",
            "range": "± 8198926.667781434"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 95409113.13333334,
            "unit": "ns",
            "range": "± 3880958.6739389147"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "3c5f164139abd4e05d990df106bceb4bf5c0159e",
          "message": "Merge pull request #90 from bielu/deps/zonetree-2.0\n\ndeps!: upgrade ZoneTree to 2.0.5 and LightningDB to 0.23.1",
          "timestamp": "2026-10-29T06:52:02Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/3c5f164139abd4e05d990df106bceb4bf5c0159e"
        },
        "date": 1794732916916,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 7884541.142857143,
            "unit": "ns",
            "range": "± 854279.5326140985"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 8724474.566666666,
            "unit": "ns",
            "range": "± 1272171.8007979486"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1473779.2,
            "unit": "ns",
            "range": "± 147856.46816384365"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 8548202.8,
            "unit": "ns",
            "range": "± 601398.5295379905"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 8621735.966666667,
            "unit": "ns",
            "range": "± 672597.349539494"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1528269.7857142857,
            "unit": "ns",
            "range": "± 174483.62521988596"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 7767313.285714285,
            "unit": "ns",
            "range": "± 82122.98669039352"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 7863571.428571428,
            "unit": "ns",
            "range": "± 189042.8081059193"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1339759.5,
            "unit": "ns",
            "range": "± 61914.67775226377"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 7785120.571428572,
            "unit": "ns",
            "range": "± 292208.4279366131"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 8613261.785714285,
            "unit": "ns",
            "range": "± 61082.250403330465"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1649653.3333333333,
            "unit": "ns",
            "range": "± 201696.76433259432"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 81254435.66666667,
            "unit": "ns",
            "range": "± 5874677.728949207"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 89297646.76666667,
            "unit": "ns",
            "range": "± 6915137.167879354"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 46041886.93333333,
            "unit": "ns",
            "range": "± 949510.7148821038"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 84906410.9,
            "unit": "ns",
            "range": "± 3329516.490669603"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 84434994.14285715,
            "unit": "ns",
            "range": "± 699643.8271113499"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 48996100.733333334,
            "unit": "ns",
            "range": "± 700074.3330974083"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 78853584.8,
            "unit": "ns",
            "range": "± 1792501.1406296513"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 81892238.14285715,
            "unit": "ns",
            "range": "± 1144552.2413776964"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 50149514.333333336,
            "unit": "ns",
            "range": "± 616825.6570857264"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 81858763.41666667,
            "unit": "ns",
            "range": "± 1697937.1881132948"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 91075744.85714285,
            "unit": "ns",
            "range": "± 633024.8491539657"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 55520375.166666664,
            "unit": "ns",
            "range": "± 763788.2755077451"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "3c5f164139abd4e05d990df106bceb4bf5c0159e",
          "message": "Merge pull request #90 from bielu/deps/zonetree-2.0\n\ndeps!: upgrade ZoneTree to 2.0.5 and LightningDB to 0.23.1",
          "timestamp": "2026-10-29T06:52:02Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/3c5f164139abd4e05d990df106bceb4bf5c0159e"
        },
        "date": 1795339653426,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 7992111.5,
            "unit": "ns",
            "range": "± 108208.62944133165"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 8031853.714285715,
            "unit": "ns",
            "range": "± 210465.8882118352"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1398651.6,
            "unit": "ns",
            "range": "± 134489.9536921412"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 8059466.1,
            "unit": "ns",
            "range": "± 552008.8815193621"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 8535179.633333333,
            "unit": "ns",
            "range": "± 581161.9857530338"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1616630.7142857143,
            "unit": "ns",
            "range": "± 153659.28527323468"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 7928732.846153846,
            "unit": "ns",
            "range": "± 449642.83767004934"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 8318210.857142857,
            "unit": "ns",
            "range": "± 149904.35159889693"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1545499.7307692308,
            "unit": "ns",
            "range": "± 117006.9660370369"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 9049713.857142856,
            "unit": "ns",
            "range": "± 1384392.363943869"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 8713086.357142856,
            "unit": "ns",
            "range": "± 513963.1239498469"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1641365.357142857,
            "unit": "ns",
            "range": "± 149202.88371767596"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 81136676.96153846,
            "unit": "ns",
            "range": "± 2718023.5563832843"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 82170057.25,
            "unit": "ns",
            "range": "± 447414.99909777177"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 46240068,
            "unit": "ns",
            "range": "± 316787.90540353896"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 81852967.26923077,
            "unit": "ns",
            "range": "± 2859139.5971980556"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 87050948.42857143,
            "unit": "ns",
            "range": "± 760352.3214999604"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 50215323.53333333,
            "unit": "ns",
            "range": "± 673186.6757327598"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 80488643.5,
            "unit": "ns",
            "range": "± 2227325.5567385377"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 85544396.92857143,
            "unit": "ns",
            "range": "± 1833679.5442613557"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 55850288.85714286,
            "unit": "ns",
            "range": "± 870233.8396347057"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 109192336.13333334,
            "unit": "ns",
            "range": "± 38021512.63335716"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 94542553.76923077,
            "unit": "ns",
            "range": "± 1108732.4067597913"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 61972981.071428575,
            "unit": "ns",
            "range": "± 978960.1764340581"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "3c5f164139abd4e05d990df106bceb4bf5c0159e",
          "message": "Merge pull request #90 from bielu/deps/zonetree-2.0\n\ndeps!: upgrade ZoneTree to 2.0.5 and LightningDB to 0.23.1",
          "timestamp": "2026-10-29T06:52:02Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/3c5f164139abd4e05d990df106bceb4bf5c0159e"
        },
        "date": 1796551239242,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 20141346.533333335,
            "unit": "ns",
            "range": "± 1361657.8896787583"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 20919562.230769232,
            "unit": "ns",
            "range": "± 1194623.9893283823"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2725286.4285714286,
            "unit": "ns",
            "range": "± 295645.9045093444"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23357811.9,
            "unit": "ns",
            "range": "± 2154604.9210083503"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23713612.423076924,
            "unit": "ns",
            "range": "± 2199059.1980860233"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3498690.5714285714,
            "unit": "ns",
            "range": "± 302657.38940551865"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 20308980.07142857,
            "unit": "ns",
            "range": "± 1424345.2581167826"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22176861.5,
            "unit": "ns",
            "range": "± 2045127.5937843097"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2927301.066666667,
            "unit": "ns",
            "range": "± 423018.8222214682"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24261018.433333334,
            "unit": "ns",
            "range": "± 2762671.5913569313"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25880970.866666667,
            "unit": "ns",
            "range": "± 3746098.005380892"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3338819.6923076925,
            "unit": "ns",
            "range": "± 260908.4786058081"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 238493379.66666666,
            "unit": "ns",
            "range": "± 11279300.57415404"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 258262488.43333334,
            "unit": "ns",
            "range": "± 5159044.120147777"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 71866351.85714285,
            "unit": "ns",
            "range": "± 1240759.4794166384"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 375934711.46666664,
            "unit": "ns",
            "range": "± 95689317.53805341"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 359828084.5,
            "unit": "ns",
            "range": "± 10644132.237158079"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 81568494.13333334,
            "unit": "ns",
            "range": "± 4405678.25723207"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 291430220.78571427,
            "unit": "ns",
            "range": "± 6127030.697704171"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 338168609.2307692,
            "unit": "ns",
            "range": "± 2429770.697545935"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 81485202.53333333,
            "unit": "ns",
            "range": "± 2629463.185690403"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 476671032.5,
            "unit": "ns",
            "range": "± 123389355.53601316"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 489755594,
            "unit": "ns",
            "range": "± 8302167.782306069"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 95506671.2,
            "unit": "ns",
            "range": "± 4683218.188862658"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "3c5f164139abd4e05d990df106bceb4bf5c0159e",
          "message": "Merge pull request #90 from bielu/deps/zonetree-2.0\n\ndeps!: upgrade ZoneTree to 2.0.5 and LightningDB to 0.23.1",
          "timestamp": "2026-10-29T06:52:02Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/3c5f164139abd4e05d990df106bceb4bf5c0159e"
        },
        "date": 1797176297493,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 27874224.166666668,
            "unit": "ns",
            "range": "± 18025248.953942258"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 20556416.653846152,
            "unit": "ns",
            "range": "± 5209050.689670142"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2373058.3,
            "unit": "ns",
            "range": "± 397466.71112815046"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 17259795.916666668,
            "unit": "ns",
            "range": "± 939655.5475391896"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 31714036.533333335,
            "unit": "ns",
            "range": "± 15085313.130442513"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2594383.5384615385,
            "unit": "ns",
            "range": "± 291629.83962568466"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 29159983.4,
            "unit": "ns",
            "range": "± 12859484.820799733"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 18234698.153846152,
            "unit": "ns",
            "range": "± 670908.227336999"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2223444,
            "unit": "ns",
            "range": "± 251577.45548722878"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 19950451.166666668,
            "unit": "ns",
            "range": "± 2380957.5556818363"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 30683426.266666666,
            "unit": "ns",
            "range": "± 9346338.555649996"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2808547.0384615385,
            "unit": "ns",
            "range": "± 602540.3975919533"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 223416900.8,
            "unit": "ns",
            "range": "± 39202203.34855831"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 211221443.36666667,
            "unit": "ns",
            "range": "± 30714730.144678906"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 61383948.07692308,
            "unit": "ns",
            "range": "± 10078195.43784461"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 305441733.5,
            "unit": "ns",
            "range": "± 43072086.81857258"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 271801839.5,
            "unit": "ns",
            "range": "± 19151151.23639988"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 68514975.92857143,
            "unit": "ns",
            "range": "± 11880737.098142907"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 244263126.34615386,
            "unit": "ns",
            "range": "± 24038100.427023824"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 309179856.85714287,
            "unit": "ns",
            "range": "± 60118748.988534"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 79561519.88461539,
            "unit": "ns",
            "range": "± 15840275.301046861"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 419340994.64285713,
            "unit": "ns",
            "range": "± 115489285.6781213"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 375080195.71428573,
            "unit": "ns",
            "range": "± 31496930.671579424"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 82043933.8,
            "unit": "ns",
            "range": "± 17997208.724404395"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "3c5f164139abd4e05d990df106bceb4bf5c0159e",
          "message": "Merge pull request #90 from bielu/deps/zonetree-2.0\n\ndeps!: upgrade ZoneTree to 2.0.5 and LightningDB to 0.23.1",
          "timestamp": "2026-10-29T06:52:02Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/3c5f164139abd4e05d990df106bceb4bf5c0159e"
        },
        "date": 1797752600096,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 21186043.9,
            "unit": "ns",
            "range": "± 1382496.5298843456"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22694826.466666665,
            "unit": "ns",
            "range": "± 2171472.4451835463"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 2946259.6153846155,
            "unit": "ns",
            "range": "± 249712.72965834776"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 24606753.333333332,
            "unit": "ns",
            "range": "± 1608799.5886025734"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 26101847.285714287,
            "unit": "ns",
            "range": "± 4266310.566433997"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3277481.5,
            "unit": "ns",
            "range": "± 387351.3936603003"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 20796748.85714286,
            "unit": "ns",
            "range": "± 1701956.9965726382"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22692833.57142857,
            "unit": "ns",
            "range": "± 2337463.2848789953"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3110749,
            "unit": "ns",
            "range": "± 564035.8712097004"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 22638044.192307692,
            "unit": "ns",
            "range": "± 878176.1969540798"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 25533647.333333332,
            "unit": "ns",
            "range": "± 2343107.2851323993"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3651710.466666667,
            "unit": "ns",
            "range": "± 434197.0407191494"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 245019526.4,
            "unit": "ns",
            "range": "± 10099427.509780632"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 256760461.85714287,
            "unit": "ns",
            "range": "± 6056010.08776969"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 76618949.2,
            "unit": "ns",
            "range": "± 2486759.5504809986"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 389040442.8,
            "unit": "ns",
            "range": "± 103418601.25696053"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 365341558.03333336,
            "unit": "ns",
            "range": "± 9182580.097633025"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 84490442.85714285,
            "unit": "ns",
            "range": "± 5166120.097195452"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 292127993.43333334,
            "unit": "ns",
            "range": "± 10405726.594055083"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 331980377.78571427,
            "unit": "ns",
            "range": "± 7043087.521770957"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83922648.92307693,
            "unit": "ns",
            "range": "± 2363771.2481562686"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 443057737.8666667,
            "unit": "ns",
            "range": "± 117213775.62757377"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 488738163.46666664,
            "unit": "ns",
            "range": "± 12802251.505893327"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 102099897.46666667,
            "unit": "ns",
            "range": "± 7843342.924797827"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "2244074+bielu@users.noreply.github.com",
            "name": "Arkadiusz Biel",
            "username": "bielu"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "d123b34ee4facee8024cd4cf5c525082ec069051",
          "message": "Merge pull request #16 from bielu/copilot/investigate-distributed-logic-approaches\n\nAdd distributed clustering with RF=2 partition replication",
          "timestamp": "2026-12-25T18:57:31Z",
          "tree_id": "af58b2bf2918347e21739ceb13b7c7c6f00ab2af",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/d123b34ee4facee8024cd4cf5c525082ec069051"
        },
        "date": 1798225391060,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 8157277.733333333,
            "unit": "ns",
            "range": "± 379330.5646442854"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 7902665,
            "unit": "ns",
            "range": "± 478898.2865025484"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1311682.5714285714,
            "unit": "ns",
            "range": "± 87229.98098194157"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 7830874.3,
            "unit": "ns",
            "range": "± 573664.5470949028"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 8254525.576923077,
            "unit": "ns",
            "range": "± 544725.5084540993"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 1604071.9,
            "unit": "ns",
            "range": "± 173168.52671429646"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 7836628.166666667,
            "unit": "ns",
            "range": "± 124563.74571087612"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 7959370.233333333,
            "unit": "ns",
            "range": "± 163223.59487370457"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1379966,
            "unit": "ns",
            "range": "± 89902.77479995135"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 8076621.566666666,
            "unit": "ns",
            "range": "± 573503.6165157445"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 8955368.866666667,
            "unit": "ns",
            "range": "± 321975.9153461342"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 1656645.3333333333,
            "unit": "ns",
            "range": "± 196548.65944873609"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 78527990.28571428,
            "unit": "ns",
            "range": "± 1193996.9427639754"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 79189336,
            "unit": "ns",
            "range": "± 1552075.7612000676"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 45121325.416666664,
            "unit": "ns",
            "range": "± 234406.78610191468"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 78976488.78571428,
            "unit": "ns",
            "range": "± 3069434.770185407"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 85292264.91666667,
            "unit": "ns",
            "range": "± 724044.9659861613"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 51187422.84615385,
            "unit": "ns",
            "range": "± 742239.335028786"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 81407120.42857143,
            "unit": "ns",
            "range": "± 2936558.444221627"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83422647.64285715,
            "unit": "ns",
            "range": "± 1089292.8128680983"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 56598498.03333333,
            "unit": "ns",
            "range": "± 1506441.6182251598"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 85229423.07692307,
            "unit": "ns",
            "range": "± 4670247.176336521"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 92041491.08333333,
            "unit": "ns",
            "range": "± 732196.1084590853"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 61342988.8,
            "unit": "ns",
            "range": "± 838359.2250244521"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Arkadiusz Biel",
            "username": "bielu",
            "email": "2244074+bielu@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "8e2dc28a0ead2e0c3fe26922a12a26c992bfd005",
          "message": "Merge pull request #82 from bielu/changeset-release/main\n\nchore: version packages",
          "timestamp": "2026-12-26T15:44:28Z",
          "url": "https://github.com/bielu/Bielu.PersistentQueues/commit/8e2dc28a0ead2e0c3fe26922a12a26c992bfd005"
        },
        "date": 1798359539080,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 64)",
            "value": 21830111.666666668,
            "unit": "ns",
            "range": "± 1270661.476848443"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 21557528.5,
            "unit": "ns",
            "range": "± 1455490.6622431092"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3132689.6428571427,
            "unit": "ns",
            "range": "± 589460.6144527851"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 22931340.533333335,
            "unit": "ns",
            "range": "± 1757256.298443476"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 23623819.57142857,
            "unit": "ns",
            "range": "± 1219128.817745907"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 64)",
            "value": 3443699.6666666665,
            "unit": "ns",
            "range": "± 341958.87493854883"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 100, MessageDataSize: 512)",
            "value": 21316453,
            "unit": "ns",
            "range": "± 1963357.2547694081"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24301850.14285714,
            "unit": "ns",
            "range": "± 3085853.7029557177"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 2889597.714285714,
            "unit": "ns",
            "range": "± 290485.167995632"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 24680502.066666666,
            "unit": "ns",
            "range": "± 1583247.9808302058"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 26258064.133333333,
            "unit": "ns",
            "range": "± 2763830.661689854"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 100, MessageDataSize: 512)",
            "value": 3684503.0714285714,
            "unit": "ns",
            "range": "± 539354.0827025935"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 64)",
            "value": 242148567,
            "unit": "ns",
            "range": "± 7018926.41051985"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 260805738.5,
            "unit": "ns",
            "range": "± 5182184.72430852"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 75604305.28571428,
            "unit": "ns",
            "range": "± 3392177.116590951"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 290620198.9285714,
            "unit": "ns",
            "range": "± 41029719.83142282"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 357552434.93333334,
            "unit": "ns",
            "range": "± 10261329.52592903"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 64)",
            "value": 81981832.26666667,
            "unit": "ns",
            "range": "± 3639526.7583195576"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.Enqueue(MessageCount: 1000, MessageDataSize: 512)",
            "value": 290878449.28571427,
            "unit": "ns",
            "range": "± 6957790.935910772"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 336880182.14285713,
            "unit": "ns",
            "range": "± 6181262.203439317"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchReceiveAndAcknowledgeAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 83926759,
            "unit": "ns",
            "range": "± 2529852.0304203844"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.ReceiveLaterAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 480423647.53333336,
            "unit": "ns",
            "range": "± 109720632.15105957"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.MoveToAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 489424109.03333336,
            "unit": "ns",
            "range": "± 9107331.366230167"
          },
          {
            "name": "Bielu.PersistentQueues.Benchmarks.RegressionBenchmark.BatchMixedOperationsAsync(MessageCount: 1000, MessageDataSize: 512)",
            "value": 96524992.15384616,
            "unit": "ns",
            "range": "± 5242177.395021857"
          }
        ]
      }
    ]
  }
}