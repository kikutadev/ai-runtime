# 製品コンセプト・仕様

現行実装と設計目標を以下に分けて記載します。

## 現行実装

通常の実行入口は `run --record LABEL -- COMMAND ...` です。常駐 broker の単一キューに同期受付し、登録 profile と label が完全一致する GPU ジョブはそのクラスを自動適用します。未観測のGPUジョブも同じキューに入り、adaptive_memory有効時は単独観測から予約を学習して自動的に並列試行の対象になります。broker 未起動時はエラーとし、直接起動への暗黙の切替は行いません。比較実験・対話端末が必要な場合のみ明示的な `direct` を使います。

`direct` は同一利用者・同一状態ディレクトリの GPU ジョブに対してカーネルの advisory flock を取得します。待機はカーネルが処理するため、ポーリングは不要です。CPU ジョブは GPU ロックを取得しません。`--try` は即時取得できない場合に 75 を返します。`status` はロックの瞬間的な観測結果であり、GPU の使用率を示しません。

exec でコマンドに置き換えるため、argv・stdio・終了コード・シグナルを変更しません。ロック FD は exec を越えて継承します。通常はコマンドの終了とともに解放されますが、コマンドが FD を閉じると早期に解放され、子孫が FD を保持すると解放が遅れます。FD を閉じるエンジンには `--supervise` を利用できます。direct 単体には FIFO・公平性・状態永続化・任意ジョブの監視機能はありません。状態ディレクトリの所有者・権限、ロックファイルの種類・所有者・権限を検査します。ユーザーが信頼する親ディレクトリを使い、実行中のロックファイルは置換しないでください。

`direct --supervise` は親が lease を保持し、直接のGPU子にもlease FDを継承させます。FDのCLOEXEC解除はfork後の子だけで行います。macOS kqueue の EVFILT_PROC/NOTE_EXIT と EVFILT_SIGNAL を使って終了・シグナルをイベント駆動で監視します。シグナルハンドラで受信状態を atomic に保存し、子の稼働中のみ1秒の復旧用 wakeup で通知が欠落した場合の再確認も行います。SIGINT/SIGTERM/SIGHUP/SIGQUIT を直接の子へ転送し、終了コード・終了シグナルを反映します。同一端末のプロセスグループで同じシグナルが子にも届く場合があります。親が SIGKILL された場合や、子が独立して background service / 子孫を起動する場合の完全な監督・排他維持は保証しません。対話的な job control は検証対象外です。

`metrics` はサンプル数と間隔を指定できる JSON Lines 出力です。I/O Kit / Core Foundation で AGXAccelerator の PerformanceStatistics を直接読み、Mach host_statistics の tick 差分と sysctl で CPU・メモリ・swap を取得します。外部コマンドは不要です。GPU 値は安定性が保証されていないドライバー統計であり、未対応・欠測は null です（CPU の最初のサンプルも null です）。短い間隔では CPU tick が進まない場合があります。GPU 使用率とメモリ量は帯域を表しません。sample_us は収集時間のみで、出力・sleep を含みません。broker はメモリ圧力を利用します。任意の memory_first broker は Mach HOST_VM_INFO64 の free_count × page size も利用します。memory_free_bytes は Mach free_count の観測値（speculative を含む）であり、回収可能なキャッシュを含む利用可能容量の推定ではありません。memory_file_backed_bytes・memory_inactive_bytes・swapout_pages（累積カウンター）も同じ VM サンプルから取得します。履歴には開始時の file-backed/inactive と swapout の観測増分も残します。履歴に開始時値と実行中の最小観測値を記録し、欠測は null とします。GPU 利用率による制御は未実装です。

比較ベンチマークは直接起動、直列、無制御並行、exec lease、supervisor lease を測定し、ジョブ別時間・終了コードと全体時間を JSON に記録します。Metal probe は実際の compute kernel の command buffer 時間とサンプル出力の検証を追加します。実エンジンの品質、cold/warm の分離、外部負荷の統制は今後の検証課題です。

### ローカル broker

`serve [--policy PROFILE.json]` は Unix domain socket を使う同一 UID 専用のフォアグラウンドサーバーです。状態ディレクトリの broker.lock で多重起動を防ぎます。ソケットは所有者のみアクセス可能で、接続相手の UID を照合します。JSON Lines で1接続1要求・1応答、要求フレーム最大1 MiB、応答フレーム最大8 MiB（改行を含む）、接続上限64です。応答が上限を超える場合は接続を無言で切断せずエラー応答を返します。受信・返信は接続ごとのスレッド、実行判断と子プロセス管理は単一 kqueue event loop で処理します。待機中の空ループはなく、基盤外の lease 競合と取消エスカレーション時に50 msの再確認、子が稼働中は250msの通知欠落対策を行います。

`submit [--resource gpu|cpu|cooperative] [--priority 0..9] [--class CLASS] [--record LABEL] -- COMMAND [ARGS...]` はジョブ ID を返します。argv と submit 時の cwd を使用し、シェル解釈はしません。broker 起動時の環境変数を継承します（クライアント環境は転送しません）。UTF-8 の argv が必要です。stdin は null で、stdout/stderr は状態ディレクトリ内のセッション別・ジョブ別ログ（ディレクトリ0700、ログ0600）に保存します。jobs / job ID / wait ID / cancel ID / shutdown を利用できます。wait はイベントで応答し、終了コードを返します。シグナル終了は128+signal、取消時のCLI終了コードは130です（JSON内には実際の子の終了状態を残します）。ID はセッション内のみ有効です。稼働・待機中のジョブと終了済み結果の合計保持上限は256件です。完了結果は受付・監視対象から外し、起動入力・子プロセス・Recorder・waiterなどの実行専用状態を解放します。jobsはID順に両者を表示します。新規受付時の満杯では最古の完了IDを除外し、未完了ジョブや永続履歴・ログを削除しません。全件が未完了なら新規受付を拒否します。待機要求は最大48件です。待機接続は250ms間隔で切断を検出し、新規 wait の受付時に切断済み waiter を除去します。接続の切断はジョブの取消ではありません。wait client は応答まで双方向接続を維持し、追加フレームを送らないようにします。

同一リソースの優先順位は指定値に待機5秒ごとに1を加えた値とし、同点なら受付順です。broker の policy に任意で `queue_order: "shortest"` を指定すると、GPU の同一実効優先度内だけで登録済みクラスの solo_ms が小さいジョブを優先します。クラス未指定の見積もりは未知として既知の見積もりの後に置き、同じ見積もりは受付順です。既定は fifo で、CPU の順序と aging、実行中ジョブの非プリエンプティブ性は変えません。CPU は最大2並列、GPU と cooperative は同じGPU受付枠・全寿命予約を使用します。既定はGPU系最大1並列です。 job/jobs/wait の submitted_us・started_us・ended_us は broker セッション内の共通 monotonic 起点からのマイクロ秒で、未開始・未終了は null です。子の開始と回収の観測時刻であり、GPU 実行区間ではありません。policy はメモリ予算・受付設定・任意のクラス別実測profileとgroupで構成します。既定の measured では GPU 最大3並列とし、同時実行クラスの全組に対して申告メモリ予算と計測済みの改善条件を 確認します。明示クラスなしの GPU ジョブは登録 profile と record label の完全一致でクラスを選び、一致しない場合、adaptive_memory有効時は自動学習済みの識別子を使用し、未知なら単独観測します。未知の明示クラスは拒否します。最上位の待機 GPU ジョブを追加できない場合、明示的な制限付きbackfill以外で後続GPUジョブは追い越しません。待機時間を重視した暫定方針であり、空き枠の利用率とトレードオフになります。メモリ圧力が正常でない場合や欠測の場合、稼働ジョブがあれば追加投入を止めます。GPU の予算は CPU ジョブのメモリを含まず、実メモリ制限でもありません。GPU lease は GPU 子が存在する間保持し、比較実験用 direct と共存します。GPU 子にのみ同じロックFDを継承させ、brokerが強制終了しても子がFDを保持する間は新しい排他GPU実行を防ぎます。CPU子には継承させません。FDを閉じるエンジンや分離した子孫、残存GPUコマンドの完全な管理は保証しません。

任意の `admission: "memory_first"` では `memory_budget_mib` を省略または0にすると起動時の物理メモリの75%を総予約上限とし、live_reservation_credit_pctが0なら25に設定します。これは上限であり、その容量が使用可能であることを意味しません。現在のheadroom・未消費予約・swap・圧力の制約は別に適用します。未計測グループの追加も許し、`max_gpu_jobs` を1〜8（既定3）に設定できます。追加候補は既知のクラスであること、稼働中と候補の申告ピーク合計が memory_budget_mib 以下であること、その合計と reserve_free_mib（既定1024 MiB）がグループ開始直前または現在の空きページで賄えること、現在の空きページが候補の peak_mib + reserve_free_mib 以上であること、現在の swap 使用量がグループ開始時以下であること、メモリ圧力が正常であることをすべて要求します。最初の GPU 子を起動する直前（lease 取得後）に空きページと swap の基準値を観測し、全 GPU 子の終了後に次のグループで取り直します。既存の swap 使用量自体は拒否理由にしません。 累積 swapout_pages がグループ開始時より増えた場合も追加を止めます。任意の cache_credit_pct（0〜50、既定0）は空きページに min(file-backed, inactive) × 指定割合を加えた推定容量を使います。この最小値は両集合の実際の共通部分ではありません。割合を割り引いても回収可能性は保証されず、圧縮済みページや speculative の再加算はしません。全ジョブの申告予算・圧力・swap の条件は維持します。最初の単独ジョブは従来どおり実行し、追加判定の欠測時は並列追加しません。既存ジョブの停止は行いません。空きページと申告予算は推定・観測であり、外部プロセスや既存ジョブの将来の確保を制限できません。メモリ余力があっても演算や帯域の競合で遅くなる可能性があります。通常 run/ai-run は broker の内部並列枠に参加します。`run [--resource gpu|cpu|cooperative] [--priority 0..9] [--record LABEL] -- COMMAND [ARGS...]` は submit と同じ受付を使い、呼び出し元の UTF-8 環境変数と cwd を引き継ぎます。broker が lease マーカーを設定し直します。stdin は閉じ、待機中に個別 stdout/stderr ログの未読分を各ストリームへ転送し、完了時に残りを出力して終了コードを返します。エンジン自身のバッファリングや出力の量により表示が遅れる場合があります。実行中の SIGINT/SIGTERM/SIGHUP は cancel を要求して終端まで待ちます。 run は通常 submit と完了通知用 wait の2要求で実行し、待機中はローカルソケットの poll でシグナルを確認します。broker の同時 wait 上限に達した場合のみ200ms間隔の job 照会へ戻ります。起動時に引数・環境・cwdをCommandへ移し、起動後に保持しません。完了時は待機者へ結果を返し、終了済み結果を別管理します。SIGKILL、接続喪失、broker の強制終了では取消を保証しません。送信結果が不明な場合は再 submit しません。対話 stdin が必要な処理は明示的な direct を利用してください。環境は同一 UID のソケットを通り、履歴に含めません。

取消時は起動した子のプロセスグループに SIGTERM を送り、直接の子が2秒後も生存する場合は SIGKILL を送ります。 取消済みの直接子が先に終了した場合も、PIDを回収する前に同じグループへSIGKILLを送り残存子孫を停止します。待機ジョブは即時に取り消します。shutdown は未完了ジョブがあれば拒否し、SIGTERM/SIGINT/SIGHUP による停止は待機・実行中ジョブを取り消します。直接の子から分離したプロセス、通常終了後に残る子孫、broker 自体の SIGKILL 時の実行・履歴復元、端末 job control は完全には管理できません。broker再起動時の未完了ジョブの再開とセッションIDの復元、製品自身によるサービス自動起動、ログの自動削除、全プロセス・GPUの厳密な同時物理ピーク計測は未実装です。適応policyの学習状態は後述のcheckpointから復元します。

### エンジン協調 stage gate

library crate の StageGate は直接実行時に gpu.lock、broker管理のcooperative時に stage.lock を永続的なFDで開き、enter / try_enter で取得します。Rust では StageGuard の Drop、C ABI では air_stage_release で解放します。C ABI は open/acquire/release/close とし、各ハンドルは単一スレッドで使用します。ロック中の重複取得はエラーです。C ABI の acquire は成功0、非ブロッキング競合1、エラー-1です。取得・解放に broker IPC や新規プロセスは不要です。カーネルの flock を利用し、待機ポーリングは行いません。

エンジンは GPU コマンドを投入する前に取得し、その区間の GPU コマンド全ての完了を確認してから解放します。CPU 前後処理とコマンドエンコードを区間の外に出せます。エンジンが正しく境界を申告することが前提です。GPU の完了、メモリ予約、優先順位、外部ジョブの排他、クラッシュ後に残る GPU コマンドの完了は保証しません。通常の GPU run/submit が全プロセス lease を保有する状態では stage gate を利用してはいけません（自己デッドロック）。

stage gate 対応エンジンを `run/submit --resource cooperative [--class CLASS] -- ENGINE ...` で起動すると、brokerは通常GPUと同じ全寿命のgpu.lockを保持・子に継承します。CPU枠の迂回はありません。cooperative子には AI_RUNTIME_COOPERATIVE=1、AI_RUNTIME_GPU_LEASE_HELD=1、AI_RUNTIME_MANAGED_STAGE=1 とbroker自身のstate directoryを設定し、StageGate::open/from_env は内側のstage.lockを取得します。新しいライブラリで再リンクしたエンジンを使用してください。StageGate::from_env は未設定・0なら None、1なら gate、その他はエラーです。通常GPU子の二重取得は拒否します。マーカーは誤設定防止用で、所有権の証明ではありません。open_in は明示パスの低レベルAPIでありマーカーを検査しません。直接実行（AI_RUNTIME_COOPERATIVE=1 または direct --resource cooperative）は比較研究用に従来のgpu.lockを工程ごとに取得しますが、メモリ予約は行いません。

cooperativeは未知構成を排他とし、複数の同時受付にはmemory_firstの明示operator class（全寿命ピーク）が必要です。通常GPUとcooperativeの混在cohortは execution_mode_conflict で待機します。CPUとcooperativeは別の枠です。ホスト圧力・swap・全寿命予約超過の受付制限と終了時のメモリ縮退を共通適用します。cooperativeの工程待機時間を通常CLIの速度学習に混ぜません。stage解放だけではメモリ予約を変更しません。明示的な動的予約契約を使用しないworkerは終了まで全寿命予約を保持します。エンジン自身が全GPU投入をgateで保護し、完了確認後に解放する必要があります。brokerはGPU同期を代行しません。同期境界の動的予約は明示memory-first classを持つcooperative直接子の `StageGate::try_reserve_mib` / `air_stage_reserve_mib` からのみ利用します。詳細なエンジン契約は [GUIDE](GUIDE.ja.md#同期境界での動的予約) を参照してください。brokerは `reserve_phase` 要求のjob ID・直接子PID・現在状態を照合し、初期宣言量を超える要求を拒否します。次工程の許可量は既存の受付計算に上書きし、元のprofile値は全寿命評価に残します。過去のピークは現在の許可量の超過とみなしません。観測欠測・現在需要を下回る縮小・リスク下での拡張は拒否し、許可量を変更しません。phase予約超過は追加受付のvetoとadaptive縮退に反映します。明示許可のない再確保を防ぐにはエンジン側の協力が必要です。

Rust の next_stage_chunk / C の air_stage_next_chunk は同種の演算投入数を、直前の完了時間に基づき調整する任意の補助関数です。待機時間は入力に含めません。目標の±20%の範囲は変更せず、1回あたり半分（切り上げ）から2倍、指定上限の範囲に制限します。欠測（時間0）では現在値を維持します。上限0は0を返します。実行時間の上限やGPUプリエンプションを保証せず、既存エンジンに自動適用しません。優先度はプロセス受付にのみ適用し、stage 内の公平性・優先制御は未実装です。

実エンジン用 benchmark は argv 内の {output} を一意の試行内パスに置換し、直接直列・直接並列・全プロセス lease・協調 CLI を比較します。決定的な単一成果物の SHA-256 とファイルサイズ、各コマンドの wall time、macOS time -l の peak RSS / footprint、試行前後の telemetry を記録します。全完了時間はハッシュ計算を含みます。個別プロセスの peak 指標の和は同時ピークではありません。実モデルの任意の設定・結果に対する一般的な性能保証はしません。

### 比較用の記録付き直接実行

`direct --record LABEL -- COMMAND ...` は既存の supervisor を利用し、通常 GPU lease を親で保持します。子にも FD を継承させるため、親の SIGKILL 時に子が FD を保持していれば lease は残ります。子による FD の閉鎖・独立した子孫の完全な管理は保証しません。元の argv、cwd、環境、stdio、終了コード/シグナルを維持します。追加の自動並列化は行いません。通常 GPU direct が inherited lease marker を検出した場合は二重取得せずエラーにします。記録なしの direct は exec 方式です。

state directory の history/ に、label（1〜96文字の非機密 ASCII 英数字・._-）、resource、source（foreground/broker）をキーとする実行記録を1件1ファイルで作ります。schema 1、ランタイムのバージョンと任意のビルドrevision、時刻、待機/実行時間、終了コード/シグナル、状態、RUSAGE_CHILDREN のピーク RSS、受付前および lease 取得後・子起動前の GPU/圧力/swap、実行中に観測したシステム全体（foregroundは既存監督ループで約1秒間隔と開始・終了境界、brokerは既存250ms watchdogと開始・終了境界の共有観測。どちらも別のtelemetry threadを起動しない）の GPU/CPU 使用率の合計・件数・最大、GPUメモリ・圧力・swap の観測最大を記録します。プロンプト・argv・cwd・環境値・出力内容は記録しません。queued/running/terminal と約10秒間隔の checkpoint を private な一時ファイルから atomic rename で公開します。fsync はファイルに対して行い、電源喪失時の完全な永続性は保証しません。最後の書き込み失敗は警告し、子の終了状態を変えません。

未完了の記録は成功扱いせず、起動元 PID と生成時刻の照合で active（起動元生存）、orphaned（起動元消滅/別プロセス）、unknown（旧記録・取得不能）を区別します。active は推論実行中の証明ではなく、自動再起動もしません。

`history` は label/resource/source/runtime_version/runtime_revision 別の成功・失敗・取消・busy・未完了件数、完了記録の待機/実行中央値・P95（失敗・取消含む）、成功のみの実行中央値・P95、サンプル平均 GPU 使用率、メモリ最大、圧力上昇の記録件数、サンプル最大 swap 増加、読み取れないファイル件数を集計します。成功時の実行時間は開始時GPU使用率の低(0〜20%)・中(21〜79%)・高(80〜100%)・欠測に分け、各件数・中央値・P95を出します。CPU/GPUサンプル件数と平均も出します。完了記録の待機・実行時間の合計と件数、最大待機時間、取消・busyの待機分布、成功記録の待機+実行時間分布・RSS分布・圧力/swap観測件数と悪化を集計します。

合計はジョブ時間の和であり、並行実行時の経過時間ではありません。待機+実行時間は最終保存等を含むCLI全体の時間ではありません。RSSはGPU割当を含む総メモリ予約量ではなく、自動受付制御に流用しません。古い記録の開始時負荷・revisionは欠測として扱います。開始時GPU使用率は一時点のホスト全体の指標であり、外部競合や並列化効果の因果推定ではありません。history --since-hours N は受付時刻を基準に期間を限定します。期間外との実行区間の重複・破損記録も確認するため全ファイルを読み、集計グループは順次JSONへ出力します。履歴はローカルのみで、削除は手動です。

broker の submit は既定で同じ履歴に記録します。明示 label がなければ有効な class 名、なければ unclassified（異種ワークロード混在）を使用します。初期記録が作れない受付は拒否し、開始/終了記録エラーは警告します。個別履歴の読み書き上限は64KiB、policy・adaptive checkpointの読み書き上限は4MiBです。broker は wait4 で子ごとの RSS を取得します（子孫を含み得ます）。記録を根拠にした自動並列化は未導入です。

## ゴール

独立した推論エンジンが混在する Apple Silicon 環境で、品質を保ったまま利用者が要求した複数ジョブの完了時間と対話時の待ち時間を短縮します。GPU・CPU・メモリ容量・メモリ帯域・I/O・熱を別々の制約として観測し、単独実行の性能も損なわないようにします。並列度の最大化や GPU 使用率 100% 自体はゴールではありません。

優先順位は次のとおりです。

1. 品質、指定した生成設定、正しい出力、ジョブの完全性を守ります。勝手な量子化、解像度・ステップ数削減、モデル切替は行いません。
2. 実際の混合ワークロードの完了時間、スループット、対話応答時間を改善します。
3. メモリ効率、再ロード削減、電力効率、安定性を改善します。メモリは余力があれば使って構いません。

## 対象と差別化

- Apple Silicon / macOS の単一ホスト、Rust を第一対象とします。M1 Max 32GB が最初の実機です。GPU の種類や API 対応を検出し、利用できない計測値は欠測として扱います。
- 画像生成（拡散、自己回帰）、LLM、音声生成、外部 GPU ジョブを混在させられる構成とします。第一の検証対象は既存の画像生成 CLI と LLM の組み合わせです。
- モデルサーバーの内部バッチングと競合せず、サーバーごと・モデルごと・ジョブごとの横断的 admission control を担います。将来の協調実行で工程単位まで改善します。
- 個別モデルの品質研究、カーネル実装、量子化、LoRA、生成 UI は各モデルの責務です。共通基盤は別プロセス・別リポジトリで、各モデルは単体利用可能です。操作クライアントは任意であり、基盤は特定の UI に依存しません。クラスタ管理、モデル配布、独自推論フレームワークの開発は当面対象外です。

## 利用者と操作

対象はローカル AI 利用者、研究開発者、複数 AI エージェントです。CLI とローカル IPC を基本とし、必要に応じて API、外部クライアント連携、MCP アダプターを追加します。コアは UI や特定のエージェント製品なしで使えます。

操作の候補（仕様案）は submit / run / status / list / cancel / wait / bench です。実行時に argv を保持し、シェル解釈を不要にします。利用者は優先度、リソース要求のヒント、期限、出力先等を指定できるようにします。対話・バッチ・排他ベンチマークを区別します。標準出力、標準エラー、終了コード、成果物への参照は元エンジンの意味を維持します。

## 構成と責任境界

- クライアント: 要求と進捗を扱います。
- Broker: 待ち行列、受付制御、資源予算、優先度と公平性、ジョブ状態、実行・終了・復旧を管理します。OS の GPU スケジューラーは置き換えません。
- Telemetry: GPU busy、CPU、メモリプレッシャー、swap 増分、I/O、温度/電力、ジョブの各工程時間を可能な範囲で取得します。GPU 帯域、GPU 時間、キャッシュ等については、利用可能な Metal 計測・Instruments の検証を区別します。GPU busy だけで演算と帯域のボトルネックを断定しません。
- Engine adapters: 外部 CLI または既存サーバーを起動・呼び出し、能力（常駐、バッチ、キャンセル、協調粒度、資源見積）を申告します。機能がなければプロセス単位で扱います。
- Optional cooperative protocol: エンジンが工程・コマンドバッファ境界の安全な区切りと完了を通知し、次の投入許可を要求します。モデル内部のアルゴリズムや精度には触れません。すでに投入した GPU コマンドの強制プリエンプト、外部アプリの強制停止、ハードウェア資源の厳密な分割は保証しません。

## 最適化の研究対象

| 層 | 研究内容 |
| --- | --- |
| 受付 | GPU 高負荷ジョブの同時数、CPU/I/O との重ね合わせ、外部負荷の検知 |
| 予測 | モデル・解像度・ステップ・コンテキスト長別の時間、メモリピーク、競合コストの実測推定 |
| 選択 | FIFO、優先度・aging、短いジョブ優先、重み付き公平性、適応並列度の比較 |
| 常駐 | 利用可能なメモリ、ロードコストと再利用頻度に応じたエンジン常駐・退避。共有重みはエンジンが対応する場合のみ |
| 協調 | CPU 前後処理と GPU 推論の重ね合わせ、工程・拡散ステップ・トークン境界の協調、Metal コマンドバッファ投入量の調整 |
| 高度化 | 競合行列、帯域・演算特性の補完、既存サーバー内バッチングとの連携、オンライン探索と外部負荷対応 |

細粒度化は同期・IPC・キャッシュ再利用損失を測定し、遅くなる場合は採用しません。低優先度でも飢餓を防ぎます。外部アプリは観測対象にできますが、この基盤を経由しないジョブの実行制御は保証しません。

## 評価と公開の原則

固定ジョブ集合で直接単独・直列・無制御並列・基盤経由を比較します。ジョブごとの生成品質、完了時間、待ち時間、全ジョブ完了時間、同種ジョブのスループット、混合ワークロードの内訳、P50/P95 遅延、メモリピーク、swap 増分、GPU 時間、電力・操作応答性を記録します。環境、エンジン revision、プロンプト/seed/設定、cold/warm、同時数、試行回数を明記し、最速の比較方式に勝てないケースも公開します。

OSS として再現可能なベンチマーク、サンプル設定、アダプター仕様、導入手順を提供します。非公開の個人用パス、ログ、モデル重み、認証情報は配布しません。ローカル IPC は利用者権限で動作し、任意の外部公開 API や特権をデフォルトで要求しません。

### 受付判断の履歴

新しい broker の job/jobs/wait は wait_reason（現在の待機理由、待機終了後は null）と broker_evidence を返します。queue_reason_us は broker が観測した理由区間の累積マイクロ秒です。slot_limit、memory_pressure_or_missing、observed_reservation_exceeded、unknown_class、memory_budget、measured_policy、memory_telemetry_missing、swap_growth、cohort_headroom、live_headroom、external_lease、behind_head、scheduling を区別します。最初に該当した理由であり、同時に成立する全制約や因果関係ではありません。キュー順の後続は behind_head とします。進行中の区間は理由変更・起動・取消時に閉じます。受付から起動処理開始までの計測であり、既存の queue_ms と厳密には一致しません。gpu_children_at_start と peak_gpu_children は broker が観測した GPU 子の稼働数（自身を含む）で、GPU カーネルの同時実行数ではありません。終端時に履歴へ保存し、古い記録は欠測です。history の groups[].broker_evidence と insights に理由別時間、成功時の最大同時稼働数別実行時間、長い待機の上位5グループ、成功しても圧力・swap の悪化を観測したグループを出力します。推論の因果比較や自動予算変更には使用しません。

### プロセス物理メモリの観測

記録付き foreground と broker は直接子プロセスに対し macOS の proc_pid_rusage / RUSAGE_INFO_V4 を呼び、ri_lifetime_max_phys_footprint を取得します。稼働中の watchdog は250ms、イベント時にも確認し、各子への照会は200ms間隔以上に抑えます。終端時に observed_child_peak_footprint_bytes（取得できた lifetime max の最大値）と child_footprint_samples を保存します。終了直前のピークを逃すこと、照会できないこと、wrapper や子孫プロセスの使用量を含まないことがあります。GPUを含むホスト全体の消費量や必要メモリの保証ではありません。history の successful_observed_child_peak_footprint_bytes は成功時の count / samples / median / p95 / max を集計します。旧記録と欠測はゼロと扱いません。申告予算の検討材料であり、自動的な並列許可や予算引き下げには使いません。

### 子孫プロセスの物理メモリ

記録付き実行は直接子の観測に加え、proc_listchildpids で生存する子孫を最大64プロセスまで探索します。各サンプルで親PIDを照合し、全ホストのプロセス一覧は走査しません。tree_footprint の peak_sampled_sum_bytes は各観測時点の ri_phys_footprint の合計の最大値、largest_observed_lifetime_peak_bytes は個別 lifetime max の最大値です。個別ピークを足し合わせません。max_processes、samples、検出可能な失敗・探索上限を示す incomplete_samples、total_sample_us、max_sample_us も終端記録に保存します。history の successful_tree_footprint は成功記録を集計し、旧履歴の未観測は observed_runs=0 です。親子の生成・終了競合、再親子化、短命な子、カーネルの照会失敗などで見落とす可能性があり、合計は原子的なスナップショットでも物理RAMの重複なしの総量でもありません。incomplete_samples=0 は完全な捕捉を保証しません。予算自動変更には使用しません。

起動を試みた GPU broker ジョブでは非機密 label と同じ形式に限り class と、その時点のプロファイル declared_peak_mib を broker_evidence に記録します。history の reservations はクラス・予算ごとに、成功/非成功、観測あり、申告超過の件数と観測最大値、不完全観測の件数を集計します。比較値は子孫の同時合計ピークと個別 lifetime peak 最大の大きい方です。未計測・旧記録・未起動取消は超過なしとみなしません。insights.reservation_exceeded_groups に超過したグループを出します。超過なしは予算が十分である証明ではありません。broker は稼働中 GPU ジョブについて同じ比較値が申告予算を超えたことを観測した場合、当該ジョブの終了まで新規 GPU の並列受付を抑制します（observed_reservation_exceeded）。既存ジョブは停止せず、CPU 受付と単独 GPU 起動は変更しません。既存の周期サンプルを再利用し、欠測から超過を推定したり、履歴によって予算を自動変更したりしません。

履歴の foreground_queue_overlap は完了済み GPU ジョブの待機時刻と、記録済み foreground GPU 実行時刻の重複を読み出し時に集計します。時刻差と単調時計の計測値が1秒を超えて異なる区間、欠測、未完了、busy は対象外です。期間指定は待機側の受付時刻に適用し、期間前に開始した実行も重複対象にします。同時に待つジョブごとに時間を加算し、単一 foreground と重なる時間、複数との重複、記録された foreground と重ならない時間を分け、単一重複の実行側上位5構成を表示します。実行区間は lease の厳密な保持区間ではなく、因果や短縮可能時間を示しません。追加サンプリングはありません。

`history` の insights.profile_calibration は broker GPU のラベル・runtime version・revision ごとに試験用 profile 候補を算出します。単独実行の成功3件以上、子孫観測3回以上かつ検出された不完全観測0、開始/実行中の圧力正常、swap/swapout の観測増分なし、既知の revision と正の実行時間・footprint を要求します。失敗した開始済みジョブ、リスク、欠測、未完了が同じ集計群にあれば候補を出しません。単独の実行時間中央値と、並列成功も含む観測最大 footprint、および正常な単独実行中のホストGPU割当増分の最大のうち大きい方を2倍して128MiB単位に切り上げた peak_mib を出します。開始時のGPU割当・使用中バイトを既存snapshotへ保存します。ホストGPU割当増分は開始前と実行中ピークの差（負値は0）であり、外部GPU利用者やドライバキャッシュも含み得ます。単独はbroker内部の同時数1であってホストの独占を保証しません。個別ジョブの確定メモリ使用量とみなさず、ツリー値と合算しません。旧記録や欠測から増分を推定しません。tree_only_trial_peak_mib、host_gpu_growth_trial_floor_mib、solo_host_gpu_growth_samplesを比較し、欠測や外部負荷を確認してください。手動試験用の推定値であり、自動 policy 変更・メモリ上限保証ではありません。期間指定を使う場合はその範囲だけの証拠です。ラベルには同一エンジン版・設定が必要です。

policy の live_reservation_credit_pct（0〜50、固定予算時の既定0、ホスト由来予算時の既定25、memory_firstのみ）は、稼働中 GPU ジョブの観測 footprint を申告予約額で上限を設けて割り引き、現在の headroom と未消費予約（全申告ピークの合計 + reserve - 割引額）を比較します。500ms以内かつ不完全観測が検出されていないサンプルのみ使い、欠測・古いサンプルは割引0です。候補の予約は全額、総予算・swap・圧力・観測超過の制約は維持します。追加受付に古い開始時 headroom は使いません。未消費予約不足は outstanding_reservation、起動時割引額は broker_evidence.live_reservation_credit_mib、history では件数と最大値を記録します。footprint は実際の空きページとの厳密な対応ではなく割引率は実験値です。


memory_first でも、候補追加で構成されるグループに、候補クラスを含む実測済みの部分組（多重集合）があり、その wall_ms が単独時間合計の95%以上なら measured_interference で待機させます。未知組の試験は引き続き許容します。既存ジョブを停止せず、組の測定値は policy の明示値のみ使用します。相互作用で有利になる大きな組まで抑制し得る保守的な判定です。

history の insights.interference は broker GPU の同一 launcher PID・生成時刻・runtime version/revision 内の実行区間を復元し、連結した重複区間がちょうど2ジョブで、双方の観測ピーク並列数が2の組を集計します。壁時計の区間長と単調時計の run_ms が100msを超えて異なる場合や未完了を含む組は比較から除きます。対象期間の境界をまたぐ組も除外します。組の開始時GPU負荷帯、ラベル、wall time、重複時間、単独の同負荷帯の成功件数を出します。同じ revision・負荷帯で単独成功各3件以上、同時開始に近い組（100ms以内かつ短い方の実行時間の10%以内）のうち正常圧力・swap/swapout増分なしの組が3件以上、かつ同組に不適格な観測がない場合のみ中央値比を出します。失敗や欠測で基準を満たさない場合は比を出しません。開始時負荷帯は外部競合を統制するものではなく、GPUカーネル重複や因果推定ではありません。追加サンプリング・自動policy更新はありません。

履歴の実行識別子がある場合、同一ラベルでも異なる識別子の基準や混合組を分離します。recent_mixed_cohorts は2〜8件の独立した同時開始異種組を、実行識別子・runtime版・開始負荷帯・各メンバーの読込帯とキャッシュ帯の組で集計します。直近5組を保持し、正常な完全観測の件数・wall中央値を示します。同じ条件の各単独基準と混合組がそれぞれ3件以上、すべて適格、最大/最小1.25以下で、負荷・読込帯が既知の場合に限り単独合計/混合wallの観測比を出します。キャッシュ未観測は未観測として別扱いし、因果推定や自動受付変更には使用しません。

時間差開始の2ジョブは同時開始の pairs に混ぜず、staggered_pairs に実行開始順・開始時負荷帯・revision 別で集計します。正常圧力・swap/swapout増分なしの成功組の開始間隔・重複時間・個別実行時間・全完了時間、時刻と整合する queue_ms がある後続の待機・応答を出します。後続が先行開始後に受付された場合だけ later_arrival_runs と受付差を記録します。単独の先行ジョブと正常な時間差組が各3件以上で全組正常の場合のみ先行処理の観測時間比を出します。時間差実行の計測は同時開始の policy groups の値には使いません。

memory_first の policy profile には任意の max_cohort_jobs（1〜8）を指定できます。稼働中と候補の全GPUジョブ数がいずれかの profile の上限を超える場合は profile_cohort_limit で待ちます。未指定は全体上限を使います。memory_first の groups は2〜8件（measured と offline wave は2〜3件）を受け付けます。候補クラスの同種ジョブ数に対応する実測組があり、jobs/ms が単独またはそれより小さい同種の実測組の最高値の1.05倍未満なら measured_throughput_saturation で追加を止めます。異種間の単純な件数比較はしません。既存の不利な部分組・メモリ・圧力・swap・超過条件も維持します。中間の同時数を抑制すると、より大きな組の探索も止まる場合があります。計測値は同じ条件の反復に基づいて設定してください。

履歴の interference.homogeneous_cohorts は同一ラベル・revision・開始時GPU負荷帯の1〜8件の独立した同時開始組を集計します。全ジョブの実行区間に共通の重複があり、観測ピーク数が組の件数と一致し、開始時刻の差が100ms以内かつ最短実行時間の10%以内の場合に限ります。正常な組の wall 時間中央値と jobs/s を出し、比較の双方が3組以上かつ全組正常な場合のみ、最良の小さい組との処理能力比を出します。rolling で連続した組を独立コホートとして数えません。

追加GPU受付で予約予算・cohort_headroom・live_headroom・outstanding_reservation が不足した場合は、判定に使った required_mib / available_mib / cohort_jobs を理由別の最大不足時点だけ broker_evidence.admission_shortfalls に保持します。history は理由別にジョブ数と最大不足・その時点の値を集計します。欠測は推測せず、追加サンプリングや無制限のイベント保存は行いません。


`ai-runtime reload` は起動時に指定した policy ファイルを再検証し、待機・実行・取消中ジョブが存在しない場合にのみ同じbrokerで更新します。読込・検証失敗時は旧設定を維持します。policy未指定で起動した場合は拒否します。完了ジョブID、ログ、セッションを維持し、採用した世代番号（セッション内1始まり）を GPU ジョブの broker_evidence.policy_generation に記録します。自動再読込は行いません。運用者はファイルをatomic renameしてから reload します。


同時開始の pairs.member_timing は、クラス別の正常な単独実行と正常な混合実行の個別実行時間中央値を比較します。同一ラベルの組は2件を一つのラベルにまとめます。正常組3件以上・全組正常かつ対象ラベルの同負荷帯単独成功3件以上の場合のみ observed_slowdown を出します。これは待機を含まない実行時間比であり、応答時間や因果効果ではありません。

## 制限付きバックフィル

memory_first の backfill_max_jobs（0〜8、既定0）を正にすると、GPUの先頭要求が候補依存の制約で追加できない場合に限り、後続の登録済み要求を同じ受付判定で試します。未登録の実行中ジョブ、圧力悪化、swap増分、予約超過、欠測、枠不足では追加しません。先頭と同じ指定優先度で、先頭ごとの追越数が上限未満の場合に、最大16候補から条件に合うものを選びます。FIFOでは受付順の最初の適格候補、shortestではcacheを考慮した実効見積コストが最小の適格候補（同点は受付順）を選びます。実行中の登録済みジョブの solo_ms から経過時間を引いた最短見積残時間を窓とし、候補の solo_ms × 1.5 + 250ms が窓以内かつ5秒以内の場合のみ許可します。実行中のbackfillは最大1件。取消中の実行も対象外です。実測値は上限時間ではなく、先頭の開始時刻を保証するEASY backfillとは異なります。追越回数・実行時間窓の制限は追越の反復を抑えるもので、実行時間や他の優先度要求による遅延の上限は保証しません。

個別の broker_evidence.backfilled は追越理由と見積窓・候補コスト、bypassed_by_jobs はその先頭を追い越した受付回数です。history の backfilled_runs、bypassed_runs、bypassed_by_jobs、backfill_over_estimate_runs で集計します。起動失敗も受付試行として数え、実行時間の欠測時に超過を推測しません。

unknown_classの待機区間は、実行中の未登録ジョブがあればrunning:LABEL、なければ待機先頭のqueued:LABELに帰属します。直接の拒否理由を持つ先頭の待機時間を対象とし、behind_headは推測で配分しません。区間ごとに一つの原因を記録し、同一ジョブの帰属キーは32種類まで（超過はother:）。historyのunknown_blocker_usはその集計、unknown_class_unattributed_usは旧記録など帰属できない時間です。実際に登録すれば短縮できる時間を保証するものではありません。

## 実行完了時のメモリ適応制御

memory_first policy の adaptive_memory（既定 false）を有効にすると、brokerがGPUジョブの終了時に既存のfootprintと圧力・swap・swapout観測を評価します。観測ピークが現行予約を超えた場合、またはホスト全体のメモリリスクを検出した場合、現在のGPUコホートが空になるまで追加受付を adaptive_cohort_drain で止めます。実行中のジョブは中断しません。登録済みの該当クラスを単独実行へ縮退します。ホスト全体のリスクは当該クラスが原因という意味ではありません。未知クラスは下記の自動学習によって並列試行へ移行します。

予約超過時は観測ピークの2倍を128MiB単位に切り上げて現行予約を増やします。総予算を超える補正は適用せず、該当クラスを単独のまま維持します。復帰条件は成功・単独・圧力正常・swap/swapout増分なし・正のfootprint・観測3回以上・不完全観測なしの連続3実行です。復帰中に必要な余裕が増えれば予約を上げて回数をリセットし、欠測や失敗でも回数をリセットします。最初の復帰上限は縮退前の上限と2の小さい方です。3以上への復帰は、縮退前の設定上限以内で2件から連続して登録済みの有利な同種実測組に限ります。各段階で正常な独立同時開始の同種組を3回確認すると上限を1増やします。全メンバーが成功・正常圧力・swap/swapout増分なし・完全footprint観測3回以上・予約以内で、観測同時数が組の件数と一致し、開始時刻差が100ms以内かつ最短実行時間の10%以内である必要があります。混合・rolling・小さい組は復帰根拠にしません。実際のwallが同サイズの登録時間の1.25倍以内で、次の登録組の予測jobs/sが現在の実測jobs/sより5%以上高く、総予算内に収まることを要求します。不合格の対象組は正常組の回数をリセットし、メモリリスクでは再縮退します。拒否理由（memory_evidence / memory_budget / missing_duration / reference_regression / marginal_throughput）は cohort_adaptation.rejection_reason と history の cohort_adaptation_rejections に記録します。状態が変わらない拒否ではcheckpointの書込みを省略します。実測曲線が不十分な場合は2以下のままとします。総予算や明示した並列上限を超える拡張や予約の自動減額は行いません。次の構成でも既存の全受付条件を満たす必要があります。これは既知構成の回復であり、新規構成の性能保証や探索ではありません。

ai-runtime policy は実効プロファイルと現在のdrain状態を返します。個別履歴の broker_evidence.memory_adaptation は理由、観測ピーク、予約・上限の前後、正常単独回数、予算不足の有無を保存します。history は理由別件数を集計します。新規サンプリング、常駐スレッド、全履歴走査は追加しません。既知のメモリリスクは別カウンターの欠測で隠しません。新しい記録では開始時swapoutも保存します。

補正値と復帰状態はprivate stateの adaptive-memory.json にatomic renameで保存し、設定ファイルは変更しません。同じ正規化済みpolicyのreload・再起動では引き継ぎます。総予約上限の拡大または現在headroom照合の有効化（live_reservation_credit_pct 0から正値）のみの変更では、既存の観測・予約・個別上限を検証して保持します。それ以外のpolicy変更は旧学習値を適用せず新しい基準を保存します。adaptive_memoryの明示的な無効化はチェックポイントを削除します。旧設定との整合性・スキーマ・予算・上限を検証し、不正なチェックポイントでは起動/再読込を拒否します。旧学習値を暗黙に減額して起動しません。保存失敗時は実行中ジョブを維持し、追加GPU受付を adaptive_checkpoint_error で停止します。GPU完了時・reload・shutdownで保存を再試行し、明示的shutdownは保存できなければ拒否します。policy の checkpoint_error で失敗状態を確認できます。memory_adaptation の checkpoint_saved と checkpoint_write_us、history の adaptive_checkpoint_writes / failures / max_write_us（適応イベントに付随する保存のみ）で保存結果を確認できます。明示profileの通常完了では書き込みを追加しません。起動・reload・状態変更、自動学習の独立コホート観測時に保存します。強制終了で保存直前の未確定観測が失われる可能性は残り、停電耐性や完全なトランザクションは保証しません。同種組の復帰イベントは最終メンバーの broker_evidence.cohort_adaptation に記録し、history の cohort_adaptation_events で集計します。正常観測の組数、実測wall、現段階と次段階の登録wall、予算適合、保存結果を確認できます。復帰途中の組数も同じcheckpointに保存します。自動学習済みの構成は初期上限2から、下記の独立コホート観測で自動探索します。明示profileの復帰機構とは別です。

### プロセスの作業量観測

既存の200ms間隔のプロセスツリー観測で使用する proc_pid_rusage V4 のディスク読み書きバイト、ページイン、CPU時間を再利用します。CPU時間はMach timebaseでナノ秒に変換します。観測時点で生存しているプロセスのカウンターを合計し、完全なツリー観測での項目別最大値を tree_footprint.sampled_work に保持します。子孫の終了後はカウンターを回収できないため、ジョブ全体の正確な累計ではなく観測下限です。項目別最大値は同時点とは限りません。work_samples と last_work_sample_run_ms は観測の有無と終端までの未観測時間の評価に使います。履歴の successful_sampled_work はカウンター分布と読み込み量別（0、64MiB未満の正値、64MiB以上）の実行時間分布を示します。旧記録に存在しないカウンターは0とせず欠測として扱います。0の観測はキャッシュヒットやI/Oなしを証明せず、読み込み量も待ち時間そのものではありません。現時点では性能適応の入力にせず、次の実モデル反復による診断に使います。追加サンプラー、プロセス、システムコールによる反復取得は追加しません（timebaseの初回取得のみ）。

### 条件別の性能基準候補

history の insights.interference.recent_contextual_cohorts は、同種独立コホートを実装版、ラベル、先頭の開始GPU負荷帯、全メンバーの最大読み込み量区分、実並列数で分類します。各区分の最新5組を終了時刻順に保持し、全件正常かつ3組以上、観測wallの最大が最小の1.25倍以内の場合だけ candidate_wall_ms を出します。正常の条件は従来のメモリ正常条件に加え、登録クラスとラベルの一致、完全なfootprint観測3回以上、予約以内です。読み込み区分には完全観測3回以上と終端から250ms以内の観測が必要です。欠測はunknownとして基準候補を出しません。読み込み量は事後の観測であり、開始時に予測できる状態ではありません。開始時常駐率は全メンバーが同一の10%刻み（100%は別区分）の場合に分類し、欠測または不一致は未観測区分とします。比較は同一区分の有効な小さい組とのみ行います。recommendationは不足・変動大、常駐率未観測、比較対象なし、小さい組を優先（最良の小さい組に対する処理能力改善が5%未満）、改善ありを区別します。古いデータの利用を制限する場合は history --since-hours N を使用します。候補は診断用でpolicyを変更しません。

### モデルファイルの常駐観測とbackfill見積

macOSの`ai-runtime cache FILE [FILE...]` は1〜8ファイルを指定し、読み込み専用mmapとmincoreで各ファイル最大128ページを等間隔に観測します。ファイル内容は読み込まず、ページをpin・prefetchしません。ファイルサイズで重み付けした推定常駐バイトと観測ページ数、観測時間を返し、全ファイルを観測できない場合は非ゼロ終了します。ローカルの通常ファイルを対象とし、観測後はマッピングを解除します。結果は推定であり、キャッシュ保持・将来のI/O・実行時に参照する全ページを保証しません。

任意の登録profileにcache_files（絶対パス、重複なし、最大8ファイル）を指定すると開始前の観測をbroker_evidence.cache_at_startに保存します。履歴にはパスを保存しません。historyのsuccessful_cache_at_startは正常終了の開始時常駐率区分（10%未満、10〜90%未満、90%以上）別の実行時間、観測時間、欠測を集計します。欠測を常駐0%として扱いません。

任意のcache_timing（cold_solo_msはsolo_ms以上、warm_min_pctは1〜100）をcache_filesと共に指定すると、backfillだけでcoldの時間見積を考慮します。cold_solo_ms×1.5+250msが従来の見積窓と5秒上限に収まればその見積を使用します。収まらない場合、通常のwarm見積が収まる候補についてのみ、常駐率を観測して設定した閾値以上なら先行を許可します。欠測・閾値未満なら候補を見送ります。同一候補クラスは一回の探索で一回だけ観測します。通常のGPU受付、既存のメモリ判定、優先度、追越回数は変更しません。backfilled.cache_cost_basis（cold_boundまたはresident）とcache_at_selection、backfill_cache_vetoedを履歴に記録し、historyのbackfill_cache_vetoed_runsで件数を確認できます。cold_boundは時間の推定であって硬い上限ではありません。閾値は実測構成ごとに調整し、部分的に常駐したモデルを一律coldとはみなしません。

### 実モデル比較の共通検証

benchmarks/engine.pyとcohort.pyはlive_caseを共用します。brokerモードは余分なtimeラッパーを挟まず直接エンジンを起動し、brokerの観測を使用します。brokerが待機状態であること、メモリ圧力とswapカウンターを確認し、試行終了時には新規ジョブ数、完了状態、登録クラスの多重集合を比較します。実並列数は開始・終了時刻の重複から算出します。外部GPU利用者や観測できない短い競合を完全に排除する仕組みではありません。終了時のメモリリスク、成果物の不一致などでは比較を中止します。numeric_metrics_suffixは成果物と別の最大16KiBの数値JSON sidecarを読み込み、非負・有限・上限付きの値だけを収録し、ハッシュに含めずモード別の中央値と観測数を集計します。

### 外部GPU負荷の診断

metrics は既存のPerformanceStatisticsからDeviceに加えTiler/Renderer Utilizationを取得し、gpu_tiler_busy_pct、gpu_renderer_busy_pctを返します。履歴には開始時と実行中最大の値、historyのグループにはmax_system_gpu_tiler_busy_pctとmax_system_gpu_renderer_busy_pctを記録します。GPUの各値はホスト全体の別々のカウンターであり合算しません。metricsの明示実行時にのみAGCInfoのfLastSubmissionPIDを照会し、gpu_last_submission_pidとgpu_last_submission_processを表示します。これは直近の送信元のヒントで、GPU使用時間・負荷比率・現時点の実行主体を保証しません。PID再利用・終了・ドライバ差異があり得ます。欠測はnull、プロセス名とPIDは履歴に保存せず、受付判定には用いません。追加の常駐監視は設けません。sample_usは通常snapshotの取得時間であり、送信元照会・JSON出力は含みません。

### 共有ホスト観測とコホート内のリスク保持

brokerは既存event loopで1つのSamplerを所有し、稼働中のみ200ms以上の間隔で共有snapshotを全稼働中ジョブに反映します（通常watchdogの250ms）。開始・終了境界は別途観測し、idleではCPU差分基準をリセットします。ジョブごとのホスト監視スレッドは作りません。個別プロセスツリーの観測は維持します。約10秒の途中checkpointはbroker側で同期保存し、遅いストレージでは受付に影響し得ます。観測時点の共有ホスト値は個別消費量ではありません。サンプル間隔と件数の違いから旧版との単純な平均値比較にも注意が必要です。foregroundの観測は変更しません。

GPU子が存在する間、共有観測、GPU終了境界、追加受付時の圧力・headroom観測で異常圧力またはグループ開始時からのswap/swapout増加を確認した場合は、最初の理由を保持します。全GPU子が終了するまで追加GPU受付・backfillを停止し、瞬間値が正常に戻っても再開しません。現在の通常圧力・予算・headroom等の判定は維持し、欠測を正常と扱わず、欠測だけで確定リスクを保持しません。swap基準はmemory_firstの開始時観測を使用します。policyのobserved_host_riskとqueue_reason_us（observed_host_pressure / observed_host_swap_growth、現在の圧力異常時は従来のmemory_pressure_or_missing）で確認できます。リスクの発生元や未観測の短い圧迫は特定できません。既存ジョブを停止せず、次の独立コホートで保持状態をリセットします。

### 未知構成の自動学習

memory_first + adaptive_memory=true のpolicyはprofiles/groupsを省略できます。明示profileは任意の上書きです。通常のラベル付きGPU実行は、非機密のworkload labelと解決した実行ファイルのmetadataからローカル識別子を生成します。ラベルは呼出側が契約するモデル・精度・入力規模/コンテキスト上限・主要設定・間接依存の版を識別します。同じ資源需要の要求データ（プロンプト、入力画像、入力/出力/一時ファイル等）が変わっても学習を分断しません。wrapper/interpreter内の実装や重み・資源規模を変えるときはラベルを変更するか、immutableな依存を明示してください。argvや環境値そのものを保存せず、大容量ファイルを読みません。未知の版を同じラベルに入れると旧観測の誤適用となり得るため、これは呼出側の契約です。実行ファイル自体のmetadata変更では再識別します。呼出側が版付きの固定依存ファイルを宣言できる場合は、AI_RUNTIME_IDENTITY_FILES にJSON文字列配列（1〜128個の通常ファイル、各4096バイト以内、全体32768バイト以内）を指定できます。cwd相対または絶対パスを解決し、実行ファイル・ラベル・指定ファイルmetadataを別名前空間で照合します。順序・重複は無視し、個別要求の入力/出力は一覧に含めないでください。指定が不正・欠測の場合は自動学習対象外です。旧実装の任意ファイル引数付きキーの観測は別キーのまま保持し、同一ラベルというだけで合算・再資格化しません。従来の実行ファイルだけのbase keyと明示ファイルkeyは同じです。

成功した単独観測（観測3回以上、不完全観測0、圧力正常、swap/swapout増分なし、エンジンの割当報告またはホストGPU割当差分取得）から、直接子1プロセスに帰属したengine_and_treeかつエンジン割当観測3回以上の場合は1件、その他は連続2件を必要とします。初回帰属で資格化した場合はattributed_trial_readyを記録します。ツリーfootprintと該当する割当観測の大きい方の最大値を2倍し128MiB単位に切り上げます。総予算以内なら自動profileを生成し、最大2の試行枠を許します。単独性能基準の反復数・並列性能の探索条件は変更しません。失敗・リスク・欠測で未確定の観測をリセットします。予約・圧力・現在のheadroom・総上限の既存条件を維持します。学習後の超過やリスクは既存の縮退・復帰処理で扱います。

学習状態と生成されたprofileはadaptive-memory.jsonに保存され、同一policyの再起動/reloadで復元します。最大1024識別子。総予約上限の拡大・現在headroom照合の有効化以外の設定変更で学習値はリセットされます。既存の識別子のない履歴からは自動移行しません。policy.automaticにラベル、観測回数、ピークと実行時間、profilesに生成予約を表示します。broker_evidence.automatic_keyとautomatic_learning、historyのautomatic_learning_eventsで進行を確認できます。追加の監視プロセスや手動登録作業は不要です。これは正常観測に基づく試行許可であり、未知構成の初回同時起動、将来ピークの保証、異種構成の性能自動最適化は未実装です。

自動並列度探索は通常のrolling受付を妨げません。GPU子プロセスの起動・終了時刻から稼働枠数の時間積分を更新します。同種のみの連続稼働区間で、個々の実行中の平均稼働数がピーク並列数nの90%以上、成功、完全観測、正常メモリ、予約以内のときに採用します。平均稼働数と実行時間から定常処理率を推定し、n件の完了ごとに等価処理時間を1観測にまとめます。単独観測は1件ずつです。混合区間は性能学習に使用しません。追加の監視・生成・計測待機はありません。

連続稼働区間の開始GPU利用率を20ポイント幅（80〜100%は同一）に分け、さらに同じツリー観測に基づくディスク読み込み帯（0、0超64MiB未満、64MiB以上、不明）で分離し、各組合せの直近3観測を保存します。不明帯の観測は並列上限の変更に使用しません。単独2観測以上、並列3観測、最大/最小が1.25以下の中央値からjobs/sを推定します。現在の全枠の推定処理率が同じ帯の最良の小さい並列数より5%以上高ければ総予算内で1枠増やします。改善不足なら戻し、正常6観測後に再探索します。小さい並列数の比較値がない場合は、安定観測と予算があれば1枠の探索を許可します（expand_without_reference）。これは性能改善を確認したという意味ではありません。メモリリスクでは性能学習をリセットし、既存のメモリ縮退を優先します。

予算超過の未確定観測は永続的な最大値に残さず、次の正常な観測で再学習します。単独実行のホストGPU割当増分には外部負荷を含み得ます。自動profileのみ、完全なエンジン帰属のある正常単独実行で3回連続して現在予約より小さい2倍余裕の見積を得た場合、その3回の最大値から予約を更新します。欠測・非単独・リスク・適応イベントで未確定観測を破棄し、再起動時も破棄します。予算不足の復帰状態も3回の正常帰属で再資格化できますが、通常の復帰観測を経るまで上限1を保持します。明示profileは減額しません。待機中の識別子は保持し、候補の受付時に再検証します。全待機ジョブのファイルmetadataを監視周期ごとに取得しません。

履歴automatic_scaleはGPU負荷帯・sampled_read_band（0〜3）・並列数・推定jobs/s・参照値・新旧上限・保存結果を記録します。rolling_service=trueのwall_msはバッチ完了時間ではなく等価処理時間です。旧方式の性能観測はrate_modelの変更時に破棄しますが、確定メモリ予約と並列上限は保持します。未確定の部分集計は再起動で失われます。定常推定は待ち行列の関係を利用していますが、実際の総完了時間の測定とは異なります。開始負荷帯はキャッシュ・帯域・外部負荷の変化を統制しません。

### エンジンのMetal割当報告

GPUジョブの起動時にbrokerがAI_RUNTIME_METAL_REPORTを固有の出力先に設定します。対応エンジンはMetalリソースの明示確保時にcurrentAllocatedSizeを読み、ピーク観測値と回数を保持し、完了時にversion=1、pid、peak_allocated_bytes、allocation_samplesのJSON（1024バイト以下、所有者のみ読み書き）を出力できます。成功終了した直接子のPIDに一致し、通常ファイル・権限・サイズ・値の検証を通過した報告だけを採用します。単一プロセスの完全ツリー観測では、全ホストのGPU割当差分ではなくエンジン観測を予約算出の根拠にします。未対応・複数プロセス・不正報告では従来の保守的な根拠を使います。報告値は物理常駐量と別の量であり、足し算しません。既存の正常圧力・swap・予約超過の条件を維持し、報告だけで新規並列を強制しません。暗黙的なドライバ内部割当まで完全に測るものではなく、信頼できるエンジンの観測契約です。

個別履歴のengine_allocation、engine_report_status、reservation_observation_basis、solo_host_gpu_growth_bytesと、historyの対応する分布を確認できます。オフラインの旧試験候補はホスト増分を使う参考値のままです。割当高水位報告は正常終了時のみ読み取ります。

### 要求単位の完了

brokerはGPU直接子に AI_RUNTIME_REQUEST_REPORT を固有の出力先として設定します。対応エンジンは同一ディレクトリ内の所有者専用一時ファイルから原子的に置換して、JSON（8192バイト以下）を公開します。`{"version":1,"pid":123,"total_requests":2,"completed":[{"index":0,"elapsed_us":123456}]}`。総数1〜128、indexは0起点かつ重複なし、完了順のelapsed_usは非減少、開始後の報告時刻を大きく超えないこと。全スナップショットで総数・既発行の完了列は不変。GPU完了と独立成果物の公開後にだけ完了を追加します。既存watchdog/reapで読み取るため監視スレッドは追加しません。job/jobsのbroker_evidence.request_progressとstatus（active/complete/partial/invalid）で実行中も確認でき、失敗・取消後も最後の有効な部分完了を保持します。不正報告は学習や資源解放に使用しません。history.request_progressの報告済み要求数・完了数・部分完了・待機を加えた応答時間分布はエンジン報告のある履歴のみを集計します。応答時間はbroker待機とエンジンの起点からの時間を足した近似値です。未対応エンジンを1件完了とみなさず、engine_workとは別集計とし重複加算しません。

### 有界の常駐セッション

`session-open --record LABEL --input FILE [--count N] [--idle-ms MS] -- WORKER [ARGS...]` は、最初のJSON objectを伴うGPU jobを通常の単一brokerへ受付します。countは1〜128（既定8）、idle-msは1000〜30000（既定5000）。未校正の常駐メモリは推定せず、class未指定では排他的なGPU leaseを保持します。明示classはmemory_firstの既存operator profileのみ使用可能で、全寿命の最大資源需要を含む予約が必要です。総予算を超えるclassは拒否し、idle中も全予約を保持します。常駐寿命は通常の自動速度学習・回復観測から除外しますが、メモリリスク/超過時の縮退は維持します。job IDはbroker起動中のみ有効です。workerはAI_RUNTIME_SESSION_DIR、AI_RUNTIME_SESSION_CAPACITY、AI_RUNTIME_SESSION_IDLE_MSと既存AI_RUNTIME_REQUEST_REPORTを受け取ります。brokerがprivateディレクトリに64KiB以下の `session-request.json` を原子的に公開します（`{"index":0,"payload":{...}}`）。workerは受け取ったファイルを削除し、順番に処理、実GPU完了と成果物公開後に既存のrequest_progressを更新します。total_requestsは容量、completedは受付済みindexの連続prefixです。最初の結果が見えてから `session-send ID FILE` で次の一件を受付します。未完了要求がある場合、容量到達、別GPU要求の待機、リスク、終了指示中は拒否します。未完了要求を持つ間はGPU leaseを維持します。 `session-close ID`、期限、受付不能な別GPU待機・ホストリスク・予約超過で受付を閉じ、最後の要求完了後に `session-close.json` を書き、worker終了まで予約を解放しません。idle workerは終了指示から2秒を超えて応じない場合にcancel/reapし、不正な進捗報告もcancel対象とします。worker自身もbroker喪失時のidle期限+2秒で終了する必要があります。既存cancel IDは未完了の1要求とセッション全体を中止し、既公開結果は保持します。worker正常/異常終了時のプロセスグループを回収し、未完了要求が残る成功exitは失敗扱いにします。履歴には実受付数、各受付時刻の相対offset、終了理由、完了列を保存し、payloadを含めません。セッションの応答時間は各受付から完了までを計算します。`session-wait ID INDEX` は受付済みの0起点indexが完了するまで既存wait接続で待機し、その時点のjob行を返します。worker全体の終了は待ちません。未受付indexや未完了のまま終了した場合はエラー、既完了indexは失敗/取消後も成功として取得できます（不正進捗は除く）。job全体のwaitと同じ48接続上限・切断回収を使い、追加監視スレッドはありません。明示classの常駐と通常jobは既存の受付条件を満たす場合のみ同居可能です。常駐の期限・処理時間を予測するbackfillは行いません。複数pending要求、個別継続取消、同期済み工程での動的予約変更は未実装です。

任意の接続例は [examples](../examples/README.md) を参照してください。HTTP・chat・モデル固有のpayloadはruntimeの仕様ではありません。

割当報告には任意のcommand_timingを追加できます。completed、missing_gpu_times、encode_ms、commit_ms、host_wait_ms、gpu_ms、max_gpu_msを受理し、欠測数・非負有限値・最大値を検証します。historyのengine_command_timingは完了数と各時間（マイクロ秒）の分布を集計します。GPU実行時間が欠測した実行はGPU時間の分布から除外します。gpu_msは完了したcommand bufferのGPUStartTime〜GPUEndTimeの区間和であり、GPU稼働率やカーネル単位の演算時間ではありません。host_wait_msはホストが実際に完了待ちを呼んでいた時間の和であり、他スレッドやGPUの実行と重複し得ます。両者を足して全完了時間を推定しません。従来の報告はそのまま受理し、タイミングは予約や自動並列度の決定に使いません。policyは既存のreserve_free_mibとcache_credit_pctも表示します。

### 論理仕事量の報告

エンジンの割当報告に任意の work オブジェクトを追加できます。completed_requests（1〜100万）と input_tokens（完了件数以上、最大10億）の整数を使用します。独立テキスト要求をまとめる対応エンジンが正常な出力の公開後に報告します。未対応の実行は不明のままにし、1プロセス=1要求とは仮定しません。成功履歴のengine_workに報告数、論理完了数、入力トークン数、実行時間の合計とそれに対する処理率を集計します。実行時間の合計に対する処理率は同時実行全体のwall throughputとは異なります。この観測は現在の受付や予約学習にはまだ使用しません。厳密な旧brokerは新しいworkフィールドを受理しないため、対応エンジンの稼働版更新より先にbrokerを更新します。
