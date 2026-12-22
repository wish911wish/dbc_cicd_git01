


v1.0.0だけにし、1回目の検証（stg.1）で不具合が見つかってstg.2を作り、本番に出すまでを描きました。表示結果はbranch-graph-v1.0.0.pngです。

markdown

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

図の流れは次のとおりです。

機能Aをstagingに取り込み、v1.0.0-stg.1のタグを付ける
release/v1.0.0-stg.1が自動で作られ、stg環境で検証する。不具合が見つかったので、mainには取り込まない（×印）
featureで修正してstagingに取り込み、v1.0.0-stg.2のタグを付ける
release/v1.0.0-stg.2が自動で作られ、検証に合格する（四角い印）
mainに取り込み、v1.0.0のタグを付ける

×印と四角い印は、どちらもテストコードを除外したコミットです。図では検証結果を優先して「検証NG」「検証OK」と書いたので、資料に載せるときは「リリースブランチの作成時にテストコードを除外する」と一言添えてください。

stg.2を作るところで図を終えたい場合は、最後の2行（checkout mainとmerge）を消し、「検証OK」を「検証中」などに変えてください。



--------


はい、書けます。Mermaidには、ブランチの分岐とマージを描くgitGraphという記法があります。v1.2.0のリリースからv1.2.1のパッチまでを描いたもので、表示結果はbranch-graph.pngです。

markdown
```mermaid
%%{init: {"gitGraph": {"mainBranchName": "main", "mainBranchOrder": 0, "showCommitLabel": true, "rotateCommitLabel": false}}}%%
gitGraph
    commit id: "開始"
    branch staging order: 3
    commit id: "開発"
    branch feature order: 4
    commit id: "機能A"
    checkout staging
    merge feature id: "機能Aを取込"
    commit id: "調整" tag: "v1.2.0-stg.1"
    branch "release/v1.2.0-stg.1" order: 1
    commit id: "テスト除外" type: HIGHLIGHT
    checkout main
    merge "release/v1.2.0-stg.1" id: "本番 1.2.0" tag: "v1.2.0"
    checkout staging
    branch "hotfix/v1.2.1" order: 5
    checkout staging
    commit id: "機能B"
    checkout "hotfix/v1.2.1"
    commit id: "不具合修正" tag: "v1.2.1-stg.1"
    branch "release/v1.2.1-stg.1" order: 2
    commit id: "テスト除外 " type: HIGHLIGHT
    checkout main
    merge "release/v1.2.1-stg.1" id: "本番 1.2.1" tag: "v1.2.1"
    checkout staging
    merge "hotfix/v1.2.1" id: "修正を戻す"
```

四角い印が、テストコードを除外したコミットです。機能Bがv1.2.1に入らず、修正だけが本番に出ることも読み取れます。

編集するときの注意点は3つです。

idは重複できません。 2つ目の「テスト除外 」は、末尾に空白を入れて区別しています。
branchは、その時点の最新コミットからしか切れません。 そのためhotfixは「機能B」より前に書いています。
orderは上からの並び順です。 色はMermaidのテーマで決まるため、表示するツールによって変わります。

マネージャー向けの資料では、今の「全体の流れ」の図を残し、この図は「本番の不具合を直すとき」の補足に使うのがよいと思います。Gitに慣れていない人には、線の分岐より箱と矢印のほうが伝わりやすいためです。資料に組み込みますか？
