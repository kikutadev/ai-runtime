# ai-runtime 仕様

## 実行

- Apple Silicon macOS用の単一ローカルbroker。Unix socketで既存CLIを実行する。GPUジョブは実行中の推論と容量を共有する。CPU指定ジョブは別枠（最大2件）。
- ラベルはモデル、精度、入力/コンテキスト規模、主要設定、実装版を区別する。プロンプト、パス、個々の要求IDは含めない。設定変更はラベル変更で表す。
- `serve [--policy FILE]`。設定は `{"memory_budget_mib": 20480, "models":{"label":8192}}` の二項目（任意）。単位はMiB。既定上限は物理メモリから1GiBを引いた値。モデル値は事前ベンチマークの実測値とする。
- 起動時に私有履歴から正常終了・正常メモリ観測・完全process treeのラベル別ピークを読む。直接子のMetal割当報告があれば物理footprintとの最大値。未報告の単独GPUジョブはホストGPU割当増分との最大値（外部負荷の影響を含み得る）。並列時の未帰属ホスト割当を個別ジョブへ割り振らない。設定と履歴の大きい値を採用。未知ラベルは単独で計測し、適格な観測1件で使用可能。観測欠測や失敗は新規値としない。値は履歴に残り次の起動でも利用できる。
- 収容可能量 = 設定上限と、現在のfree + min(inactive, file-backed) + 管理中GPUプロセスの観測footprint - 1GiB（下限0）の小さい方。cache交差は回収可能量の近似であり厳密な下限ではない。現在使用中の資源を二重計上しないためfootprintを加える。外部負荷はホスト観測に反映される。
- 実行中の既知需要（実行中に観測したピークが大きければその値）と候補需要の合計が収容可能量以下なら起動する。未知が実行中なら他のGPUジョブを起動しない。圧力が正常でない、観測が欠測、GPU稼働中にswapout増加を観測した場合は追加を待たせる。未知は他GPUジョブがなく収容可能量が正なら起動できる。設定上限より大きい既知値のジョブはエラー（無限待ちを防ぐ）。OS強制上限ではない。
- 受付順のうち収まる最初のジョブを選ぶ。明示priority 0..9があれば高い方を先に確認。大きいジョブが待つ間も収まる小さいジョブを起動可能。連続投入時の飢餓対策やGPU競合特化は実測で必要になった場合のみ検討。
- 各完了時に再判定する。GPUのプロセスグループと排他direct実行は従来の外部lockで共存。brokerの停止・クラッシュ時は継承FDとprocess groupを用いた既存の終了管理を維持する。通常shutdownは稼働・待機ジョブがあると拒否。
- エンジン内部のバッチ、モデル常駐、KV、GPU command buffer、資源解放はエンジンの責務。工程協調・予約交渉・常駐session専用API・自動学習チェックポイントは廃止。

## CLI

```
ai-runtime run [--resource gpu|cpu] [--priority 0..9] [--record LABEL] -- COMMAND ...
ai-runtime submit [--resource gpu|cpu] [--priority 0..9] [--record LABEL] -- COMMAND ...
ai-runtime job|wait|cancel ID
ai-runtime jobs|policy|reload|shutdown
ai-runtime history [--since-hours N]
ai-runtime metrics [--samples N] [--interval-ms MS]
ai-runtime direct [--resource gpu|cpu] [--try] [--supervise] [--record LABEL] -- COMMAND ...
ai-runtime status
```

runは同期実行、submitは非同期受付。呼出元cwd・環境・argvを維持し、runはstdout/stderrと終了コードを返す。取消は管理プロセスグループへのTERM、必要時にKILL。reloadはidle時のみ。direct GPUはbrokerのGPU実行と排他。状態は私有の `AI_RUNTIME_STATE_DIR`（既定 ~/.ai-runtime）。broker不在時に暗黙のdirect切替をしない。

## 記録

各要求についてJSONをprivate historyに原子的に保存する。ラベル、版、時刻、待機時間と理由、終了コード、子のピークRSS、process tree footprint、ホスト圧力・swap・GPU利用、同時実行数、利用したメモリ値と実測値。argv・環境・プロンプトは履歴に保存しない。任意の既存Metal高水位とrequest-progress報告は観測データとして読み取るだけ。既存raw historyは保存する。集計はラベル・resource別の件数、実行・待機・footprint・実測メモリの分布、並列件数。

以前の詳細な仕様、比較試験、APIはGit履歴の683dd3f以前を参照する。現行ソースは旧policy形式や工程/session APIを維持しない。
