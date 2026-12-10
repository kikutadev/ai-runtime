# llama-server 接続例

`llama_session.py -- SERVER [ARGS...]` をresident workerとして実行します。既存モデル・chat template・cache設定は呼出側が選択し、adapterはprivate UNIX socketのみを提供して一件ずつOpenAI互換chat completionsのstreamを処理します。serverは同じprocess group/leaseを継承し、workerの正常終了時にはserverを停止・wait、不正終了時はbrokerのgroup回収を使います。専用ディレクトリの権限を検証し、serverのTCP listener・Web UI・ログ指定は受け付けません。payloadは `{"input":"/path/chat.json","output":"/path/result.jsonl","timeout_seconds":180}`。inputは通常ファイルのJSON object（8MiB以下、messagesとstream:true、n=1）。生成中は所有者専用のoutput.partialにSSEのJSONイベントをNDJSONで逐次公開し、終了reasonと[DONE]を確認した場合だけ既存出力を上書きせず最終出力を確定します。1行1MiB、総出力64MiB、要求期限1〜1800秒。失敗/通常取消時に部分ファイルを削除し、強制終了で残った部分ファイルは未確定として扱います。完了報告は確定後のみ。会話本文をbrokerに送らず、履歴には受付/完了時刻、標準出力には数値のみのTTFT・usage・timingsを残します。再利用は同一worker内のモデルが持つKV stateに従います。退避・他案件による終了をまたぐKV永続化はありません。呼出側が会話全文を保持し、必要時に新規sessionから再開します。


Runtimeのセッション契約は [SPEC](../docs/SPEC.md)、起動例は [GUIDE](../docs/GUIDE.ja.md#常駐llmセッション) を参照してください。任意のPython参照実装であり、Rust runtimeの配布物・依存関係には含まれません。
