# 0004: 回収可能キャッシュの割引評価

> Historical decision: scheduling/API portions superseded by [ADR 0013](0013-simple-memory-fit.md).

## 背景

空きページのみで判定するとファイルキャッシュが大きい環境で並列枠を使えない場合があります。XNU の [vm_statistics.h](https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/mach/vm_statistics.h) では speculative が free_count に含まれます。[memorystatus の説明](https://github.com/apple-oss-distributions/xnu/blob/main/doc/vm/memorystatus.md) では pressure 時に file-backed 等の回収を考慮します。

## 決定

既存の Memory First に任意の cache_credit_pct を追加します。min(file-backed, inactive) の指定割合だけを空きページに加算し、既定0、上限50とします。両カウンターの共通部分は取得できないため代理指標であり、回収可能容量の保証ではありません。既存のグループ予算と圧力判定に加え、累積 swapout の増加で追加を止めます。

## 代替案・影響

全 file-backed を即時利用可能とみなす方式は、読み込み中の重みや再ページインのコストを過小評価するため採用しません。inactive と file-backed を合算する方式は重複の可能性があるため採用しません。割引評価でも外部アプリの確保を制御できず、実モデルの検証が必要です。既定動作は維持します。
