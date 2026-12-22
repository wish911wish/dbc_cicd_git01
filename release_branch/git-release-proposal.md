# Gitリリース運用のご提案（タグ運用）

2026年12月22日

## 1. 運用の概要

stg環境で検証した内容だけを、テストコードなどを除いてmainブランチに取り込む運用です。stg環境に出す時点は、stagingブランチへの**タグ**で指定します。

### ブランチとタグ

| 種類 | 名前の例 | 役割 | テストコード |
|---|---|---|---|
| ブランチ | `feature/*` | 個別の開発。stagingから切る | あり |
| ブランチ | `staging` | 開発中の変更を集める | あり |
| ブランチ | `hotfix/v1.0.1` | 本番の不具合の修正 | あり |
| ブランチ | `release/v1.0.0-stg.1` | stg環境に出す内容。タグの登録で自動作成される | なし |
| ブランチ | `main` | 本番に出す内容 | なし |
| タグ | `v1.0.0-stg.1` | stg環境に出す時点。末尾は同じ版の検証回数 | あり |
| タグ | `v1.0.0` | 本番に出した版。mainに付ける（現行の`release_yyyyMMdd`からの変更を提案） | なし |

除外するディレクトリは、`.github/release-exclude.txt`に一覧で定義します。

### 手順

1. **開発:** featureブランチで開発し、PRでstagingにマージする
2. **タグの発行:** stagingに`v1.0.0-stg.1`のタグを付ける
3. **リリースブランチの作成（自動）:** テストコードを除いた`release/v1.0.0-stg.1`が作られ、stg環境に反映される
4. **stg環境での動作検証:**
   - 不合格なら、stagingで修正し、`v1.0.0-stg.2`のタグで手順3からやり直す
   - 合格なら、手順5に進む
5. **mainへのマージ:** 合格したリリースブランチからmainへPRを出し、マージコミットでマージする
6. **本番タグの付与:** mainに`v1.0.0`のタグを付け、本番環境に反映する

PRの時点で、次の内容を自動でチェックします。

- **main向けPR:** リリースブランチからのPRか、マージ後のmainがstgで検証した内容と一致するか
- **staging向けPR:** mainやリリースブランチの履歴が混ざっていないか

### ブランチの図：検証NGのあと、2回目で合格するパターン

```mermaid
%%{init: {"gitGraph": {"mainBranchName": "main", "mainBranchOrder": 0, "showCommitLabel": true, "rotateCommitLabel": false}}}%%
gitGraph
    commit id: "開始"
    branch staging order: 3
    commit id: "開発"
    branch feature order: 4
    commit id: "機能A"
    checkout staging
    merge feature id: "機能Aを取込" tag: "v1.0.0-stg.1"
    branch "release/v1.0.0-stg.1" order: 2
    commit id: "検証NG" type: REVERSE
    checkout feature
    commit id: "不具合を修正"
    checkout staging
    merge feature id: "修正を取込" tag: "v1.0.0-stg.2"
    branch "release/v1.0.0-stg.2" order: 1
    commit id: "検証OK" type: HIGHLIGHT
    checkout main
    merge "release/v1.0.0-stg.2" id: "本番 1.0.0" tag: "v1.0.0"
```

×印と四角い印は、テストコードを除外したコミットです。検証NGだった`release/v1.0.0-stg.1`はmainに取り込みません。

### ブランチの図：hotfixのパターン

v1.0.0を本番に出したあと、stagingでv1.1.0の開発（機能B）が進んでいる状態で、v1.0.0の不具合を直す例です。

```mermaid
%%{init: {"gitGraph": {"mainBranchName": "main", "mainBranchOrder": 0, "showCommitLabel": true, "rotateCommitLabel": false}}}%%
gitGraph
    commit id: "開始"
    branch staging order: 3
    commit id: "v1.0.0の開発" tag: "v1.0.0-stg.2"
    branch "release/v1.0.0-stg.2" order: 2
    commit id: "テスト除外" type: HIGHLIGHT
    checkout main
    merge "release/v1.0.0-stg.2" id: "本番 1.0.0" tag: "v1.0.0"
    checkout staging
    branch "hotfix/v1.0.1" order: 4
    checkout staging
    commit id: "機能B"
    checkout "hotfix/v1.0.1"
    commit id: "不具合を修正" tag: "v1.0.1-stg.1"
    branch "release/v1.0.1-stg.1" order: 1
    commit id: "テスト除外 " type: HIGHLIGHT
    checkout main
    merge "release/v1.0.1-stg.1" id: "本番 1.0.1" tag: "v1.0.1"
    checkout staging
    merge "hotfix/v1.0.1" id: "修正を戻す"
```

hotfixは、本番に出た`v1.0.0-stg.2`のタグから切ります。stagingから切ると、未リリースの機能Bまで本番に出てしまうためです。修正は最後にstagingにも戻し、v1.1.0に含めます。

### 注意事項

- **mainをstagingやfeatureにマージしない。** mainにはテストコードがないため、マージするとコンフリクトも警告もなく、stagingからテストコードが消えます。リリースブランチも同様です。
- **mainへのPRは「Create a merge commit」でマージする。** squashやrebaseにすると、次のリリースでコンフリクトしやすくなります。
- **リリースブランチを直接変更しない。** stgで検証した内容と、mainに入る内容がずれます。
- **登録したタグは動かさない、消さない。** 間違えた場合は、次の番号を使います。
- **hotfixの検証中は、stg環境の内容がhotfixに置き換わる。** v1.1.0を検証中だった場合は、修正を取り込んだうえで検証し直します。

## 2. やること

### 基盤チームにお願いしたいこと

| # | 内容 | 詳細 |
|---|---|---|
| 1 | タグの作成ルールの修正 | 現行の`release_yyyyMMdd`に加え、stg用のタグ（`v1.0.0-stg.1`）を追加する。本番タグの形式も見直す（下記） |
| 2 | タグの保護 | `v*`のタグの更新と削除を禁止する。本番タグを作成できる人を決める |
| 3 | mainのマージルール（ご相談） | mainへのPRを`release/*`ブランチからに限り、マージ方法を「Create a merge commit」にする。自動チェック（`check-main-pr`）を必須にする |

#### タグの作成ルールの修正案

| タグ | 現行 | 修正案 | 付ける場所 | 作成者 |
|---|---|---|---|---|
| stg用 | なし | `v1.0.0-stg.1`（版番号＋検証回数） | staging、hotfix | 自チーム |
| 本番用 | `release_yyyyMMdd`（例：`release_20261222`） | `v1.0.0`（版番号） | main | 要相談 |

本番タグは、次の理由から`v1.0.0`形式への変更をご提案します。

- **stg用のタグと対応が取れる:** `v1.0.0`が`v1.0.0-stg.2`の検証結果だと、名前で分かります。
- **同じ日に2回リリースしても重複しない:** 日付形式では、同日にhotfixを出すと名前が重なります。
- **パッチの起点を名前で探せる:** hotfixは本番に出た版のstg用タグから切るため、版番号でたどれる必要があります。

`release_yyyyMMdd`を残す場合も運用はできますが、本番タグとstg用タグの対応を別に記録する必要があります。また、ワークフローの「本番リリース済みか」の判定を、タグ名ではなくmainの履歴から調べる方式に変える必要があります。リリース日を名前で残したい場合は、タグの注釈（メッセージ）に日付を書く方法もあります。

なお、リリースブランチ（`release/v1.0.0-stg.1`）と現行のタグ（`release_20261222`）は名前の形式が異なるため、衝突しません。

ワークフローはstagingに置き、mainには事前に置く必要はありません。タグの登録とPRのチェックは、タグやPR元のブランチにあるワークフローで動くためです（PRのチェックはGitHub上で未確認）。

### 自チームでやること

| # | 内容 | 状況 |
|---|---|---|
| 1 | ワークフローの作成（リリースブランチの自動作成、PRのチェック） | 作成済み。動作確認は未実施 |
| 2 | 除外ディレクトリの定義（`release-exclude.txt`） | 対象の確定が必要 |
| 3 | stg環境へのデプロイ処理の追加 | 未着手 |
| 4 | 試験用リポジトリでの一連の動作確認 | 未着手 |
| 5 | 手順書の整備 | 作成済み（本番への反映手順は基盤チームと相談） |

## 3. 未決事項

| 項目 | 内容 | 期限 | 担当 |
|---|---|---|---|
| 本番タグの形式 | `v1.0.0`に変えるか、`release_yyyyMMdd`を残すか | 未定 | 基盤チーム |
| 基盤チームの作業 | タグの作成ルールの修正、タグの保護、mainのマージルール | 未定 | 未定 |
| 自チームの作業 | ワークフローの導入、デプロイ処理の追加、動作確認 | 未定 | 未定 |
| 本番タグの付与 | mainへのマージ後に本番タグを付ける | 未定 | 未定 |
| 本番環境への反映 | 反映の手順と実施者 | 未定 | 未定 |
| mainへのマージの承認 | 誰がPRを承認するか | 未定 | 未定 |
