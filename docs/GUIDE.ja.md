# 技術ガイド

[README（日本語）](../README.ja.md) · [仕様](SPEC.md)

以下のコマンドはリポジトリのルートで実行してください。

## CLI と計測

Rust の最低バージョンは 1.89 としています（動作確認は 1.96 と 1.99）。実行するコマンドの引数は変更せずに渡します。

```sh
cargo build --release --locked
# 別ターミナル: target/release/ai-runtime serve
target/release/ai-runtime run -- /usr/bin/true
target/release/ai-runtime run --resource cpu -- /bin/sleep 1
target/release/ai-runtime status
target/release/ai-runtime metrics --samples 5 --interval-ms 250
target/release/ai-runtime direct --supervise -- /usr/bin/true
target/release/ai-runtime direct --try -- /usr/bin/true
```

GPU ジョブは同じ状態ディレクトリを使う利用者間で排他になります。比較実験で待機しない場合は `direct --try` を指定してください（競合時の終了コード 75）。`status` はこの基盤のロック状態を示すもので、実 GPU の使用率ではありません。デフォルトは GPU で、CPU 指定は排他対象外です。状態ディレクトリは `$HOME/.ai-runtime` です（`AI_RUNTIME_STATE_DIR` で変更できます）。実行中のロックファイルは削除・置換しないでください。

明示的な direct の exec 方式はコマンドが継承 FD を維持することが前提です。FD を閉じるエンジンには `--supervise` を使うと、直接の子プロセスが終了するまで親が実行権を保持します。独立したバックグラウンドサービス・子孫プロセスの完全な監督には未対応です。基盤外からの GPU 利用は制御しません。

`metrics` は GPU 使用率、ドライバーのメモリ統計、CPU tick 差分、物理メモリ容量、メモリ圧力、swap を JSON Lines で出力します。取得できない値は null です。GPU の統計は OS バージョンによって変わり得る I/O Registry の値であり、GPU 帯域やプロセス別 GPU 時間ではありません。最初の CPU サンプルと tick が進まないサンプルは null です。

## 比較ベンチマーク

```sh
python3 benchmarks/compare.py --runtime target/release/ai-runtime
```

標準の sleep ワークロードはスケジューリング動作の確認用で、AI 推論の速度検証ではありません。実エンジンで比較するには、`--workload` で次の形式の JSON を渡してください。

```json
[
  {"resource":"gpu","argv":["/usr/bin/true"]},
  {"resource":"cpu","argv":["/bin/sleep","0.1"]}
]
```

コマンドは反復・並行実行に対応し、成果物の出力先が衝突しないものを指定してください。測定用の独立した状態ディレクトリを使うため、他のジョブが動作していない環境で測定してください。標準出力の JSON には各試行の時間・終了コードを含みますが、コマンドや出力内容は含みません。品質検証は別途必要です。

### Metal合成ベンチマーク

```sh
mkdir -p target/benchmarks
xcrun swiftc -O benchmarks/metal_probe.swift -o target/benchmarks/metal-probe
python3 benchmarks/compare.py --runtime target/release/ai-runtime --metal-probe target/benchmarks/metal-probe --repeats 5
```

実際の Metal compute kernel を用います。2種類の演算負荷（64 MiB の入力と出力、各64 dispatch、FMA 1回/64回）について、直列、無制御並列、exec lease、supervisor lease を比較します。各ジョブはウォームアップ後の GPU command buffer 時間と出力のサンプル検証結果を記録します。コマンド全体の時間には起動、初期化、パイプライン構築、バッファ確保も含まれます。GPU の時間区間は他のジョブと重なる場合があるため、その合計を実 GPU 占有時間とみなさないでください。モデル推論の性能・品質や物理的なメモリ帯域の測定ではありません。外部 GPU 負荷が低く安定した環境で反復してください。

## 常駐broker

別の端末からジョブを送信できます。serve はフォアグラウンドで動作します。

```sh
target/release/ai-runtime serve
# Another terminal:
target/release/ai-runtime submit --priority 5 -- /bin/sleep 1
target/release/ai-runtime jobs
target/release/ai-runtime job 1
target/release/ai-runtime wait 1
target/release/ai-runtime shutdown
```

`submit` が返す ID は現在の broker セッション内で有効です。標準出力・標準エラーは個別ログに保存され、job / wait がパスと終了状態を返します。cancel ID で待機中または実行中のジョブを取り消せます。stdin は閉じられ、環境変数は serve 側から継承します。対話コマンドには明示的な direct を使ってください。

GPU ジョブの同時実行数はデフォルトで1件です。計測済みプロファイルを利用する場合は、例えば次のJSONを profile.json に保存します。値は説明用です。

```json
{"memory_budget_mib":1024,"profiles":{"example":{"solo_ms":100,"peak_mib":256}},"groups":[{"classes":["example","example"],"wall_ms":140}]}
```


```sh
target/release/ai-runtime serve --policy profile.json
# Another terminal:
target/release/ai-runtime submit --class example -- /usr/bin/true
```

計測に基づいて最大3 GPU ジョブを並行実行します。CPUとcooperativeは共通の別枠で合計最大2件です。メモリ圧力が正常でない場合は並列追加を抑制します。利用者の指定する GPU クラス・メモリ予算は推定値で、ハードウェアの隔離を保証するものではありません。ローカルソケットは同一利用者専用です。ジョブ状態はプロセス内に、性能履歴とログは状態ディレクトリに残ります。自動再起動・ログ容量管理・強制終了後の復旧には未対応です。

メモリ優先モードでは、実測済みの組み合わせに限らず、既知のジョブ別予算と現在の空きページを使って並列化します。例えば以下は説明用の設定です。実モデルのピークを測定し、GPUを含むメモリ予算を別途決めてください（RSSだけでは不十分です）。

```json
{
  "admission": "memory_first",
  "max_gpu_jobs": 4,
  "memory_budget_mib": 16384,
  "reserve_free_mib": 1024,
  "profiles": {
    "example": {"solo_ms": 10000, "peak_mib": 4096}
  },
  "groups": []
}
```

`serve --policy profile.json` を起動し、`ai-runtime run --record example -- ENGINE ...` で利用します。adaptive_memoryを有効にすると未知の構成も正常な単独観測から自動学習し、並列試行へ移行します。呼び出し元の環境・作業ディレクトリを維持し、実行中のログと終了コードを返します。対話 stdin が必要な場合のみ明示的に `direct` を使います。

実エンジンで並列性を検証する例（P-Image-OSS Metal の低レイヤー condition CLI を利用、短い固定プロンプトに限った検証）です。エンジンとモデルのパス、実測したクラス別ピークは各環境で指定してください。別の端末から同じ broker に以下の2件を投入し、完了後の出力ファイルをハッシュで比較します。

```sh
ai-runtime run --record p-image-condition-short -- /usr/bin/time -l "$ENGINE" condition "$MODEL_ROOT" 'A blue ceramic cup' output-a.f32 &
ai-runtime run --record p-image-condition-short -- /usr/bin/time -l "$ENGINE" condition "$MODEL_ROOT" 'A blue ceramic cup' output-b.f32 &
wait
ai-runtime jobs
shasum -a 256 output-a.f32 output-b.f32
```

クラス登録時は `solo_ms` と `peak_mib` を実測値から設定します。今回の4トークン条件生成では単独2.87秒、ピーク物理footprint約476MiB、反復時は最大約535MiBだったため、試験運用の申告値を1GiB/件、最大2件に設定しました。この数値は長いプロンプトや別エンジンへの保証ではありません。
グループ開始時または現在の空きページに全ジョブのピーク見積と予備容量が収まるか、現在の空きページに追加候補が収まるかを別々に確認します。swap がグループ開始時より増えた場合や圧力が正常でない場合、追加だけを抑制します。空きページ、申告予算、メモリ圧力は実メモリの予約や性能保証ではありません。空きメモリの履歴は successful_start_free_memory_bytes と successful_min_free_memory_bytes で確認できます。

IPC・常駐 RSS・ジョブ実行時間を比較するには、次のコマンドを使います。

```sh
python3 benchmarks/broker.py --runtime target/release/ai-runtime --repeats 5
python3 benchmarks/broker.py --runtime target/release/ai-runtime --probe target/benchmarks/metal-probe --repeats 5
```

前者は sleep による制御試験、後者は実 Metal カーネルによる試験です。AI 推論性能の測定ではありません。 最大8件を比較する場合は `--jobs 8 --memory-first-budget-mib 2048 --reserve-free-mib 512` を追加できます（小さな合成負荷向けの例）。peak_parallel は broker の共通 monotonic 時刻から計算した子プロセスの最大重複数で、GPU 同時演算数ではありません。 キャッシュ活用の比較には `--cache-credit-pct 25` を追加します。同じ試行内で空きページのみの方式と交互比較できます。policy の `cache_credit_pct` は0〜50（既定0）で、file-backed と inactive の小さい方の割合を容量見積に加えます。回収を保証する値ではなく、実モデルで検証するまで既定を変えません。累積 swapout の増加でも並列追加を抑えます。試験用の未消費予約方式は同じベンチマークに `--live-reservation-credit-pct 50` を追加して、現在の headroom と既に確保したメモリの割引を照合する方式を比較できます。cache creditを指定した場合は同じ値を使います。起動時の割引額も記録します。履歴の successful_swapout_observed_runs と successful_max_swapout_growth_pages はホスト全体の観測値です。

## GPU工程単位の協調（実験機能）

対応する推論エンジンは GPU を使う区間だけ共有 lease を取得できます。Rust ではこのリポジトリの library crate を依存先にし、C/C++/Swift では `include/ai_runtime.h` と `libai_runtime.a` を利用します。

```rust
use ai_runtime::StageGate;

let mut gate = StageGate::from_env()?;
// CPU preparation outside the gate.
{
    let _stage = gate.as_mut().map(StageGate::enter).transpose()?;
    // Submit Metal work and WAIT for completion here.
}
// CPU postprocessing outside the gate.
```

上のコードは接続例です（Metal処理は省略しています）。実際の Metal 実装例は [stage_probe.swift](../benchmarks/stage_probe.swift) を参照してください。エンジン自身が GPU の処理完了を確認してから guard を解放します。gate は GPU 同期を代行しません。同じ state directory を使ってください。

対応済みエンジンは `run --resource cooperative -- ENGINE ...` または `submit --resource cooperative -- ENGINE ...` で起動します。起動側が `AI_RUNTIME_COOPERATIVE=1` を設定します。エンジンは `StageGate::from_env()` で無効時に通常動作を維持します。通常GPU run / submit は全プロセスleaseのマーカーを設定し、StageGate::open/from_envは二重取得を拒否します。broker管理のcooperativeでは専用マーカーによって別のstage.lockを使います。マーカーは誤設定防止用で、OSによる所有権証明ではありません。手動で環境を削除・上書きした場合や別のロックを直接開く場合は保護されません。broker管理の協調プロセスはGPU枠・全寿命のメモリ予約・外部排他leaseを通常GPUジョブと共有し、更新したライブラリの内側stage.lockで同期します。未知は排他、明示memory-first classで協調同士の並列受付を行います。通常GPUとの混在はまだ許可しません。全GPU投入箇所をエンジン側で保護してください。工程ごとの動的予約は下記の明示契約で使用可能です。厳密な優先度・強制プリエンプトは未実装です。

次のコマンドでベンチマークを再現できます。

```sh
cargo build --release --locked
mkdir -p target/benchmarks
xcrun swiftc -O -I include benchmarks/stage_probe.swift target/release/libai_runtime.a -o target/benchmarks/stage-probe
python3 benchmarks/stage.py --runtime target/release/ai-runtime --probe target/benchmarks/stage-probe --repeats 5
```

2プロセスが依存関係のある Metal 演算と固定量の CPU 処理を行い、コマンドバッファあたりの dispatch 数1/4/16/32を比較します。生成AI推論ではありません。各試行の wall time、GPU時間区間、lease待ち時間、CPUチェックサム、数値検証の結果、macOS のプロセス peak RSS、Metal allocated size（終了時点の値）を出力します。RSS を GPU のピークやシステム全体のピークと解釈しないでください。

### 同期境界での動的予約

明示的なmemory-first classを指定したcooperative workerは、初期profileを上限とし、GPU同期・不要な資源解放の後に予約を変更できます。Rustは `StageGate::try_reserve_mib(requested_mib, metal_bytes)`、C/Swiftは `air_stage_reserve_mib(gate, requested_mib, metal_bytes)` を使用します。requested_mibは次工程全体（CPU側を含む）の最大物理メモリ予算、metal_bytesは境界での実際のMetal割当バイト数です。

- 変更前に全GPU投入・非同期処理が完了し、不要なメモリの解放が完了していること。
- brokerは直接子PIDに対する新鮮な完全process tree footprintを測定し、その値と申告Metal割当の最大が新予約以下の場合だけ縮小します。OSの物理footprintとMetal割当には重なりがあるため加算しません。この測定はエンジンによる将来需要の保証を代替しません。
- 拡張は確保前に要求し、共通の予算・実測headroom・swap・圧力・cohort条件を通過した場合だけ許可します。拒否時には以前の許可内に留まるかworkerを終了します。GPU gateを保持したまま要求・待機しません。拡張の待機キューは作らず、許可を再試行できるのはworkerが必要資源を保持し続けない場合です。
- Rustのtrue / falseは許可 / 変更なし、Cの0 / 1は同じ意味です。エラー（C -1）または応答喪失の場合は以後の確保・GPU投入を行わずworkerを終了します。SDKはIPCエラー時のgateを閉じます。予約はOS強制メモリ上限ではありません。全handleで境界を同期する責務はエンジン側にあります。
- job/historyのphase_reservationに現在量・最小量・変更回数・拒否回数・観測超過を保持します。history集計では最大予約削減量の分布・拒否・超過を確認できます。既存profileの全寿命ピークと現在の許可量を区別し、観測超過時は追加受付を止め、adaptive_memory有効時は縮退に使用します。通常GPU、未知class、直接実行はこの契約を使用しません。

### 実エンジンとの連携と検証

既存の同期型 Metal エンジンでは GPU command buffer のエンコード後、commit 直前に guard を取得し、waitUntilCompleted の後に解放します。例えば Rust のエンジンに `Option<Mutex<StageGate>>` を保持させ、初期化時に `StageGate::from_env()?.map(Mutex::new)` を使います。全ての GPU 投入経路（初期化・診断・リカバリを含む）を監査してください。次のコードは既存 submit 内の例です（実際の Metal オブジェクトはエンジン側のものです）。

```rust
let mut gate = self.stage_gate.as_ref()
    .map(|g| g.lock().map_err(|_| std::io::Error::other("stage mutex poisoned")))
    .transpose()?;
let _guard = gate.as_mut().map(|g| g.enter()).transpose()?;
command_buffer.commit();
command_buffer.wait_until_completed();
// Check completion status and propagate failures; guard drops here.
```

非同期 engine では GPU 完了イベントまで guard を保持する設計が必要であり、この例をそのまま適用してはいけません。並列時も同じ設定・seed・入力・出力形式を固定して比較してください。

`benchmarks/engine.py` は実エンジンの任意の CLI を比較します。ローカルで次の形式の JSON を用意してください。

```json
{
  "jobs": [
    {"id":"job-a","argv":["engine","generate","fixed-input","--output","{output}"],"suffix":".png"}
  ]
}
```

```sh
python3 benchmarks/engine.py --runtime target/release/ai-runtime --manifest workload.json --repeats 3
```

argv は利用する実エンジンに合わせてください（上記は形式例です）。各コマンドは一意の指定出力を作成し、反復・並列実行できる必要があります。協調モードを使うには engine が opt-in API に対応している必要があります。直接直列、直接並列、全プロセス lease、協調 CLI の各方式を比較し、macOS time -l の peak RSS と peak memory footprint、全完了時間（ハッシュ計算込み）、出力サイズ・SHA-256、各試行の前後の telemetry を JSON に記録します。出力が非決定的なエンジンには別の品質指標が必要です。同一条件で反復して再現性を確認してください。1方式1回では統計的な速度改善を評価できません。出力画像・コマンド・モデルパスは結果 JSON に含めず、検証用出力は試行終了時に削除します。異なる試行間の外部負荷や熱は別途統制してください。

## 常駐LLMセッション

任意の参照実装として既存のllama-server（UNIX socket対応版）を利用します。runtime本体はこのプロトコルに依存しません。モデル、コンテキスト長、量子化、推論設定はそのエンジンの引数で指定します。独立したHTTPデーモンを常時起動する必要はありません。

```sh
# chat.json: messages、stream:true、その他chat completionsの設定
# request.json: {"input":"/absolute/chat.json","output":"/absolute/result.jsonl"}
ai-runtime session-open --record qwen-chat --input request.json --count 8 \
  --idle-ms 10000 -- python3 examples/llama_session.py -- /path/to/llama-server \
  -m /path/to/model.gguf -ngl all --parallel 1
# 返されたjob IDを指定
ai-runtime session-wait ID 0
ai-runtime session-send ID next-request.json
ai-runtime session-wait ID 1
ai-runtime session-close ID
ai-runtime wait ID
```

生成中は指定出力の `.partial` を読み取れます。最終JSONLは正常完了時のみ確定します。次の要求は会話全体を保持したJSONを渡してください。同じworkerで既存モデルのprefix/KV再利用を使います。同居不能な他GPU要求や期限でworkerが終了した場合は新規sessionから会話全体を再送します。モデル内部のキャッシュ実装と品質はエンジンに依存します。計測の根拠は[実測](assets/resident-llama.json)、制約と完了契約は[仕様](SPEC.md)を参照してください。

## 記録付き実行

```sh
ai-runtime run --record model-profile -- ENGINE ARGS...
ai-runtime history --since-hours 24
ai-runtime submit --record model-profile -- ENGINE ARGS...
```

ラベルには設定・モデル・実装バージョンを区別できる非機密のASCII英数字と . _ - （1〜96文字）を使います。foregroundはsupervisor、brokerは子プロセス単位のwait4でRSSを記録します。約1秒ごとのホスト統計を集約し、約10秒ごとに途中経過を保存します。未完了の記録は起動元の生存・消滅・不明に分類し、自動再試行はしません。詳細な記録形式、プロセス終了や継承FDの制約は[仕様](SPEC.md)を参照してください。通常のbatchにはまだ共通履歴がありません。

履歴は label/resource/source/ランタイムバージョン/ビルドrevision ごとに集計します。同じラベルでもエンジン設定が異なるデータは混ぜないでください。開始時GPU負荷別の件数・中央値・P95、CPU/GPUサンプル件数を確認し、少数・欠測の記録を速度改善の根拠にしないでください。revision を記録するビルド方法は [CONTRIBUTING](../CONTRIBUTING.md) を参照してください。

性能改善の優先順位を決めるには total_queue_ms / max_queue_ms と successful_queue_plus_run を確認してください。成功時の RSS 分布・圧力/swap 観測件数も確認し、欠測をゼロ扱いしないでください。起動コストの変更は benchmarks/compare.py の --previous-runtime で旧バージョンと交互に計測できます。

```sh
python3 benchmarks/compare.py --runtime target/release/ai-runtime --previous-runtime /path/to/previous/ai-runtime --launch-only --launch-repeats 50
```

## 待ち行列の順序を比較する

broker の policy JSON に `"queue_order": "shortest"` を追加すると、実効優先度が同じ GPU ジョブの中で、クラスの solo_ms が短いものを先に実行します。既定は `"fifo"` です。並列化を許可したくない場合は groups を空配列にしてください。実行中のジョブを途中で止める機能ではありません。

日常の履歴を使った非プリエンプティブ・単一GPUのリプレイ:

```sh
python3 benchmarks/replay_queue.py
python3 -m unittest discover -s benchmarks -p 'test_replay_queue.py'
```

成功した foreground GPU ジョブの受付時刻と観測実行時間を再利用します。予測はシミュレーション内ですでに完了した同一ラベル・バージョン・revision の中央値（既定2件以上）だけを使います。比較対象は FIFO、過去記録による予測、実時間を事前に知っている仮想的な短時間優先です。いずれも優先度は同じと仮定し、5秒ごとの aging を維持します。最後の方式は実行可能な予測器ではありません。失敗・取消・未完了・他リソースは除外し、件数を出します。出力は集計値だけでラベルや生ログを含みません。実際のGPU競合、メモリ帯域、品質、キャンセルの効果は再現しません。

## 長時間GPU処理中の短時間ジョブ

既存の stage-probe を使い、長い Metal 処理の最初の command buffer が投入された後に短いジョブを起動します。直接並列、全プロセス lease、stage lease を交互反復し、短いジョブの応答時間・総完了時間・GPU時間・RSS・出力検証を比較します。

```sh
cargo build --release --locked
mkdir -p target/benchmarks
xcrun swiftc -O -I include benchmarks/stage_probe.swift target/release/libai_runtime.a -o target/benchmarks/stage-probe
ai-runtime direct --try -- python3 benchmarks/stage_latency.py --runtime target/release/ai-runtime --probe target/benchmarks/stage-probe --repeats 5 --chunks 1 4 16 32
```

外側の lease は他の協調ジョブとの排他用で、各試行は隔離した内側の lease を使用します。外部負荷なしの比較では busy の場合は実験を開始しません。外部推論と競合する条件を測る場合は外側の ai-runtime direct --try -- を省いてベンチマークを直接実行します。内側の lease は維持します。外部ジョブは停止せず、GPU driver の外部負荷を別途記録し、排他条件の結果と混ぜません。これは合成 Metal 処理であり実モデルの性能ではありません。

粒度の適応制御を比較するには `--targets-us 5000 15000` を追加します。長時間プローブが4演算から開始し、直前の command buffer の完了までの時間（lease 待機を除く）を使って次の演算数を1〜32に調整します。短時間プローブは固定です。各構成は試行ごとに順序を混ぜ、中央値・P95・最大保持時間と実際の演算数を記録します。5回のP95は最大値に相当し、長期的なテール性能の推定には標本数が不足しています。目標時間は制御の目安であり、強制的な時間上限ではありません。実運用でこの関数を使う場合も、同種の演算で比較し、GPU の完了を確認してから lease を解放してください。

実エンジンの比較（benchmarks/engine.py）では、各 manifest job に任意の arrival_ms（既定0）を指定できます。長時間ジョブを起動した後で短時間ジョブを投入し、予定受付から完了までの response_ms と、全ジョブ完了の makespan_ms を比較します。出力ハッシュは全ジョブ完了後に取得し、計測時間に混ぜません。固定時刻の投入であり、GPU の実際の開始通知とは異なります。

受付制御の調査には `ai-runtime history --since-hours 24` の insights を利用します。top_wait_groups は待ち時間の大きいグループ、broker_queue_reason_us は新しい broker の理由別累積時間、successful_memory_risk_groups は成功してもホストのメモリ悪化が観測されたグループです。個別ジョブは `ai-runtime jobs` / `ai-runtime job ID` の wait_reason と broker_evidence で確認できます。古い履歴の理由は推定せず、observed_runs で観測範囲を確認します。

メモリ予算の評価には history の successful_observed_child_peak_footprint_bytes を利用します。GPU を使うエンジンを直接起動した場合の物理 footprint と RSS を別々に比較できます。/usr/bin/time 等でエンジンを包むと直接子は wrapper になるため、この測定ではエンジンを直接指定してください。短時間で終了した子のピークは欠測または過小観測の可能性があります。独立した外部計測、反復、圧力・swap 観測と合わせて予算を決めます。


### VAE とテキスト処理の混合計測

P-Image-OSS Metal の既存 1664×2432 latent を使う例です。MODEL_ROOT は tokenizer・text_encoder・vae を含むディレクトリ、LATENT は実生成の latent.f32 を指定します。新規の空の検証ディレクトリから実行し、直列 broker と memory_first の各設定で出力名を分けます。クラスの予算はこの構成の観測値に限定します。

```sh
"$ENGINE" resize-latent "$LATENT" 1664 2432 1248 1824 input.f32
export P_IMAGE_VAE_BATCH=4 P_IMAGE_VAE_HALF=8 P_IMAGE_VAE_OVERLAP=64
export P_IMAGE_VAE_PREFETCH=0
ai-runtime run --record p-image-vae-1248x1824-half8-b4-o64 -- "$ENGINE" decode \
  "$MODEL_ROOT/vae/diffusion_pytorch_model.safetensors" "$MODEL_ROOT/vae/config.json" \
  input.f32 1248 1824 image.png &
long_pid=$!
sleep 1
ai-runtime run --record p-image-condition-short -- \
  "$ENGINE" condition "$MODEL_ROOT" 'A blue ceramic cup' text.f32
wait "$long_pid"
ai-runtime jobs
ai-runtime history
shasum -a 256 image.png text.f32
```

試験の memory_first policy は上記2クラス（それぞれ peak_mib 1024、solo_ms は VAE 19500 / condition 2870）、max_gpu_jobs 2、memory_budget_mib 2048、reserve_free_mib 1024、cache_credit_pct 25、groups [] です。直列 broker は policy なしで起動し、コマンドの --class 指定を除きます。別の状態ディレクトリでの直接比較は本番の GPU lease を共有しないため、ホスト負荷と圧力を観測して研究時に限って利用します。

wrapper を含む実行では successful_tree_footprint の peak_sampled_sum_bytes と largest_observed_lifetime_peak_bytes を比較します。前者は同時に観測した合計のピーク、後者は個々のプロセスの最大ピークです。max_processes、samples、incomplete_samples と計測時間も確認します。直接子だけの旧記録は子孫の計測結果として扱いません。

待機側だけでなく実行側の検証対象を選ぶには、`ai-runtime history` の `insights.foreground_queue_overlap` を参照します。`top_foreground_runs` は記録上単一の foreground 実行と重なった待機時間が長い構成です。複数重複・非重複・欠測も確認し、実行順序の比較や工程単位の並列化を試す候補を選びます。待機時間の削減見込みや実際の GPU カーネル競合を直接示す値ではありません。

未知構成の並列化には手動profile追加は不要です。memory_first + adaptive_memory=trueで、同じ非機密ラベル・実行版の正常な単独観測2回（完全なエンジン帰属は1回）を蓄積すると、自動profileを生成します。`ai-runtime policy` のautomaticとprofiles、`ai-runtime history` のautomatic_learning_eventsを確認してください。旧来のinsights.profile_calibrationは参考用のオフライン分析です。実行識別子のない過去の履歴は自動移行しません。学習後は通常要求から並列度を探索します。policy.automaticのbandsとhistoryのautomatic_scale_eventsで負荷帯・実完了率・枠の増減理由を確認できます。連続投入のCPU対照はbenchmarks/automatic_scale.pyで再現できます。

### 実運用brokerの直列・並列反復比較

既存brokerに登録したラベルを使用します。各ジョブの argv に成果物パスの {output} を一つ含め、manifest を用意してください。例えば同じ条件エンコードを2件比較する場合、以下のように指定します。

```json
{"jobs":[
  {"id":"a","label":"p-image-condition-short","argv":["ENGINE","condition","MODEL_ROOT","A blue ceramic cup","{output}"],"suffix":".f32"},
  {"id":"b","label":"p-image-condition-short","argv":["ENGINE","condition","MODEL_ROOT","A blue ceramic cup","{output}"],"suffix":".f32"}
]}
```

ENGINE と MODEL_ROOT を実際のパスに置換してください。

```sh
python3 benchmarks/engine.py --runtime target/release/ai-runtime \
  --manifest manifest.json --repeats 3 --modes broker_serial broker_parallel
ai-runtime history
```

同一broker経由で、直列と同時投入を交互に測定します。実際の重複数は履歴で確認します。既存ジョブがある場合は待機や競合が測定結果に含まれるため、負荷条件も記録してください。タイムアウト時は同期クライアントへ取消シグナルを送り、接続切断等で取消が完了しない場合は jobs を確認してください。[実測例](assets/condition-broker-benchmark.json)。

長短混合の再現には、VAE/conditionの例の同一入力と設定を使い、manifest の VAE を arrival_ms: 0、condition を arrival_ms: 1000 にします。同じ broker_serial/broker_parallel モードで比較します。直列モードはクライアントで順次投入する基準のため、到着時刻からの応答時間にはクライアント側待機を含み、brokerの queue_ms とは異なります。時間差の実行観測は history の insights.interference.staggered_pairs を参照します。[長短混合の実測](assets/mixed-stage-broker-benchmark.json)。

同種の並列数を比較するには、同一argv・labelのジョブを異なるidで2〜8件用意し、既存の broker_parallel モードで各3回以上測ります。実際の同時数と時間は jobs / history の insights.interference.homogeneous_cohorts で確認します。profile の max_cohort_jobs はその構成を含む全GPUジョブ数の上限です。例えば軽量構成4・重い構成2とすると、軽量だけなら4、重い構成を含む場合は最大2となります。groups に同種の実測wall_msを登録すると、既存の小さい組に対する処理能力の改善が5%未満の場合、追加を抑制します。実測は [2〜4並列比較](assets/condition-concurrency-benchmark.json) を参照してください。

上限を増やしても、要求件数と実際の同時数が一致するとは限りません。history の broker_evidence.admission_shortfalls は追加受付が拒否された理由別に必要量と利用可能量、最大不足を表示します。実測に基づく予約や圧力の制約を維持し、要求件数をGPUの飽和点として扱わないでください。[4〜8件投入の実測](assets/condition-saturation-benchmark.json)。

設定を変更するときは、起動時のpolicyファイルをatomic renameで置き換え、`ai-runtime reload` を実行します。未完了ジョブがある場合は拒否されます。設定検証が失敗した場合も稼働中の設定は維持されるため、ファイルを修正または復元してください。ジョブIDやセッションは変わりません。historyの個別記録とjobsのbroker_evidence.policy_generationで適用世代を確認できます。 [6並列・予約方式の実測](assets/condition-reservation-benchmark.json)。

複数ファイルを出力するエンジンは、manifest の各jobに artifact_suffixes を指定できます。例: suffix が .out、artifact_suffixes が ["-positive-context.f32","-positive-pooled.f32"] なら、{output} を共通prefixとして、指定した2ファイルを比較します。各ファイルのサイズ・SHA-256と順序付き集合のハッシュを記録し、可変の計測JSON等は比較対象から明示的に除きます。異種組の個別実行時間の比較は history の insights.interference.pairs[].member_timing を参照します。[実測例](assets/cross-engine-condition-benchmark.json)。

通常は、ラベルと実行ファイル版を識別に使います。ラベルはモデル・設定・入力規模・wrapperや重みの版を区別してください。個別プロンプト・画像・一時ファイル名をラベルに入れません。版を固定した依存ファイルのmetadataまで識別したい場合は、環境変数 `AI_RUNTIME_IDENTITY_FILES='["model.safetensors","engine.py"]'` を指定します。不正・欠測の明示一覧は自動学習しません。

先頭要求が追加実行できないとき、待機年齢にかかわらず同じ指定優先度の短い要求を限定的に先行させるには memory_first policy に `"backfill_max_jobs": 1` を指定し、idle時にreloadします。0で従来の先頭待ちになります。時間見積は保証ではないため、個別待機・応答と全完了時間を比較し、見積超過をhistoryのbroker_evidenceで確認してください。[比較データ](assets/backfill-mixed-benchmark.json)。

メモリ適応制御は memory_first policy に `"adaptive_memory": true` を追加して有効にします。`ai-runtime policy` で現在の実効予約と並列上限を確認できます。異常後は連続3回の正常な単独実行を確認して最大2並列へ戻ります。登録済みの有利な同種実測組が連続してある場合は、各並列数の正常な同時実行3組から1枠ずつ復帰します。補正はprivate stateの adaptive-memory.json に保存され、同じpolicyのreload・再起動で引き継がれます。policyを変更した場合は学習値を引き継ぎません。checkpoint_error がtrueの場合は保存先を確認し、正常化してからreloadしてください。破損したチェックポイントは自動で破棄しないため、原因と補正値を確認した上で運用者が復旧してください。実モデルではなく32MiBのCPU確保を使う制御試験は `python3 benchmarks/adaptive_memory.py --runtime target/release/ai-runtime --repeats 3` で再現できます。[実測](assets/adaptive-memory-benchmark.json)。再起動を挟む試験は同じコマンドに `--restart-between-stages` を追加します。[再起動の実測](assets/adaptive-checkpoint-benchmark.json)。1〜4並列の基準測定と段階的復帰を比較するには `--ramp-to-four` を追加します。[復帰の実測](assets/adaptive-ramp-benchmark.json)。

I/O・CPU観測の確認: `python3 benchmarks/sampled_work.py --runtime target/release/ai-runtime`。CPUのみの3構成を各3回実行し、8MiBのファイル読み書き（対象ファイルだけF_NOCACHE）、250ms CPU処理、sleepの観測値を比較します。GPU推論のベンチではありません。historyの successful_sampled_work から読み込み量と実行時間分布を確認できます。既存記録の欠測や終了前の観測間隔に注意してください。[実測](assets/sampled-work-benchmark.json)。

モデルの読み込み状態を調べるには `ai-runtime cache /path/to/model.safetensors` を使用します。profileのcache_filesに対象ファイルを登録すれば、開始時の常駐観測がhistoryに残ります。cache_timingでcold_solo_msとwarm_min_pctを登録する前に、同一構成のcold/warm実測を比較してください。設定例はSPECを参照してください。[実モデル比較](assets/condition-cache-residency-benchmark.json)。

並列数ごとの実モデル比較は、既存engine benchmarkと同じ形式で1ジョブのmanifestを作り、`python3 benchmarks/cohort.py --runtime target/release/ai-runtime --manifest manifest.json --sizes 1 2 3 4 --repeats 3 --output evidence.json` を実行します。現行brokerを利用し、他のジョブやメモリ圧力、成果物不一致が観測された場合は中断します。投入数と実同時数を区別します。出力ファイルは新規パスを指定してください。

### LLMの実生成と異種ベンチマーク

llama.cppのllama-completionを使う例（モデルは[公式GGUF](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF)のQ4_K_Mを別途取得）。

```sh
ai-runtime run --record qwen25-05b-q4km-128-metal -- \
  python3 benchmarks/llama_completion.py --llama /path/to/llama-completion \
  --model /path/to/model.gguf --output completion.txt --tokens 128
```

CPU限定の診断にはrunの--resource cpuとスクリプトの--cpuを両方指定します。固定入力・seed・greedy、warmupなしで生成し、completion.txtとcompletion.txt.metrics.jsonを作ります。後者はprompt/decodeの実測時間と回数、プロセス起動から最初の可視出力までの時間を含みます。最初の可視出力はpipe上の観測であり厳密なtoken callbackのTTFTではありません。brokerの待機時間も別に扱います。

engine.pyのmanifestでは、LLMジョブのargvに上記スクリプトと--output {output}、suffixに.txt、numeric_metrics_suffixに.metrics.jsonを指定します。画像ジョブと同じmanifestに入れ、--modes broker_serial broker_parallel --repeats 3で比較します。数値sidecarは成果物ハッシュから除外し、中央値と観測数をモード別に集計します。live brokerでは自動学習済みまたは明示profileがあれば並列試行の対象になります。実並列数を確認してください。サブプロセスを持つラッパーはtime -lの親プロセスの値だけで予約を決めず、historyのツリー観測値を使用してください。

GPU使用率が高い場合は `ai-runtime status` と `ai-runtime metrics --samples 12 --interval-ms 250` を比較してください。brokerにGPUジョブがなくても高い場合は外部負荷があり得ます。gpu_last_submission_process/PIDは直近送信元のヒントです。個別GPU時間の詳細計測には権限のある環境でpowermetricsの--samplers tasks --show-process-gpuやMetal System Traceを使用します。プロセス名だけで停止を判断しないでください。

共有ホスト観測の比較は `python3 benchmarks/shared_sampling.py --before /path/to/old/ai-runtime --after target/release/ai-runtime` で再現できます。GPUタグ付きCPU sleepの6並列を各3回比較し、スレッド数・RSS・記録の観測数を確認します。実GPUの推論速度比較ではありません。稼働中のコホートで確認されたホストリスクは `ai-runtime policy` のobserved_host_riskと後続の待機理由を確認してください。

P-Imageの工程別観測を比較するには `python3 benchmarks/phase_memory.py --before OLD_BINARY --after NEW_BINARY --components COMPONENT_DIR --checkpoint Q4_DIR --latent INPUT_F32 --source-width W --source-height H --output evidence.json` を使用します。元latentの縦横比を維持した小さい1-step refinementを通常brokerで実行し、画像・latentのハッシュと工程境界のfootprint/Metal割当、後続の累積ピーク増分を区別します。単独比較に外部ジョブが混ざった場合は採用せず、空き512MiB未満・圧力異常では開始しません。予約減額は実行しません。境界と完了step/layerのサンプルは真のピークの下限に過ぎず、この計測だけで上限契約を保証できません。

工程別計測ではencode_start_memoryとencode_seconds（対応エンジンのみ）も比較します。VAE終了時からのfootprint減少はGPU割当の減少と同じ量ではありません。工程別ピークや割当の観測を次の協調実行設計に利用します。

対応エンジンではhistoryのbroker_evidence.reservation_observation_bases、engine_allocation_peak_bytes、solo_host_gpu_growth_bytesを比較できます。engine_and_treeはエンジンの明示割当高水位と完全ツリー観測を用いた予約根拠であり、ホスト割当の増分は別の診断値です。

### Metalの非同期重みロード比較

P-Imageの対応バイナリを使用し、通常のai-run経由でthreaded prefetchと最大2 command buffer・重みバッファ再利用を交互に比較します。モデルのコピーやglobal policyの変更は行いません。出力hash、予約根拠、GPU実行区間、ホスト待ち、footprint、メモリ圧力とswapを記録します。他のbrokerジョブや不足したheadroomがある場合は中止します。

```sh
python3 benchmarks/text_pipeline.py --engine "$ENGINE" --model "$MODEL_ROOT" --output text-pipeline.json --repeats 3
```

GPUのない制御テストと実GPU速度比較を区別してください。

### 重み共有packed batch

P-Imageの明示バッチCLIは独立した最大8プロンプト（合計1024トークン以内）を1回の推論で処理します。出力は入力順の連結f32（5120要素/token）、stdout JSONのtoken_lengthsで分割します。ai-runtimeには1ジョブとして通常受付され、個々のCLIを自動結合するわけではありません。

```sh
ai-run p-image-condition-packed4 -- "$ENGINE" condition-batch "$MODEL_ROOT" output.f32 "A blue ceramic cup" "A red fox in a forest" "Moonlight over water" "A blue ceramic cup"
python3 benchmarks/text_batch.py --engine "$ENGINE" --model "$MODEL_ROOT" --output text-batch.json --repeats 3
```

直列・broker並列・packed batchの同一仕事量を比較し、各出力のバイト一致、メモリ圧力・swap、実並列度、command buffer数とGPU実行区間和を記録します。他ジョブ混入を除外し、同じエンジン・変更されていないモデルでのみ中断後の --resume を使います。単一プロセスのピークは複数プロセス同時の合計ピークではありません。
