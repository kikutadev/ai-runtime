# ADR 0002: 共有カーネル lease による協調 stage gate

> Historical decision: scheduling/API portions superseded by [ADR 0013](0013-simple-memory-fit.md).

## 背景
プロセス全体の GPU lease は CPU 前後処理中にも GPU 実行権を占有します。細粒度の GPU 投入制御には低コストで安全な境界の指定が必要です。

## 決定
既存の gpu.lock を共通 Rust library に切り出し、engine opt-in の stage gate（Rust RAII と C ABI）で取得・解放します。エンジンが GPU work の完了を確認します。cooperative submit は全プロセス lease を保持せず、CPU と同じ受付枠を使います。実測で適切な粒度を比較します。

## 不採用
各コマンドバッファに JSON RPC を必須化する案は、毎回の通信・スケジューラー往復を増やすため、初期検証の基準に適しません。ドライバーへの非公開介入、投入済みコマンドの強制プリエンプトは対象外です。

## 影響
通常の全プロセス lease と相互排他できますが、同じジョブによる二重取得は避ける必要があります。stage の優先度・公平性・メモリ予算は中央で統制しません。必要性と追加コストを計測したうえで協調プロトコルを拡張します。GPU 完了を確認しないエンジンを安全に協調できるとはみなしません。
