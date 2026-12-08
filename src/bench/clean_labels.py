"""Thử làm sạch nhãn train (nhãn suy từ số sao) rồi train lại NB / SVM / LR, đo trên nhãn gán tay.

    docker compose exec spark-worker python3 -m src.bench.clean_labels

Cách tìm nhãn nghi sai: lấy xác suất out-of-fold của LR trên train (5 fold, tách theo sản phẩm, nên
model không bao giờ chấm câu nó đã học). Nhãn bị nghi sai khi:
    nhãn tích cực (4–5 sao)        mà P(tích cực) <= LO
    nhãn không tích cực (1–3 sao)  mà P(tích cực) >= HI

Các biến thể:
    base      giữ nguyên nhãn theo số sao
    drop      bỏ các dòng nghi sai
    flip      đảo nhãn các dòng nghi sai
    flip_pos  chỉ đảo nhãn "4–5 sao nhưng nội dung chê" (nhóm này gán tay thấy model đúng ~87%),
              giữ nguyên nhóm "1–3 sao nhưng nội dung khen" (nhóm này model đúng chỉ ~34%)

Đánh giá:
    stars   4.000 review test, nhãn theo số sao  (giống các bảng trước)
    human   300 review ngẫu nhiên của test, nhãn gán tay; "lẫn lộn" tính là không tích cực, bỏ "không rõ"
    hi_neg / lo_pos  100 + 100 review lệch sao (từ stream), nhãn gán tay
Ghi data/bench/eval/clean_results.json + model vào data/bench/models/try/<model>_<biến thể>.joblib
"""
import json
import os
import time

import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import accuracy_score, f1_score, precision_recall_fscore_support
from sklearn.model_selection import GroupKFold

from src.bench.models import MODEL_DIR
from src.bench.train_ml import GRID

DATA = os.getenv("BENCH_DATA", "/data/bench")
BEST = {"nb": 0.3, "lr": 10.0, "svm": 0.3}          # tham số tốt nhất đã dò ở train_ml.py
LO, HI = 0.2, 0.8


def build(name):
    return GRID[name][0](BEST[name])


def metrics(y, p):
    """y, p: mảng bool (True = tích cực). Lớp 'neg' = không tích cực."""
    pr, rc, f1, _ = precision_recall_fscore_support(~y, ~p, average="binary", zero_division=0)
    pr_p, rc_p, f1_p, _ = precision_recall_fscore_support(y, p, average="binary", zero_division=0)
    return {"n": int(len(y)), "accuracy": round(accuracy_score(y, p), 4),
            "macro_f1": round(f1_score(y, p, average="macro"), 4),
            "precision_neg": round(pr, 4), "recall_neg": round(rc, 4), "f1_neg": round(f1, 4),
            "precision_pos": round(pr_p, 4), "recall_pos": round(rc_p, 4), "f1_pos": round(f1_p, 4),
            "confusion": {"tp": int((y & p).sum()), "fn": int((y & ~p).sum()),
                          "fp": int((~y & p).sum()), "tn": int((~y & ~p).sum())}}


def boot_diff(y, a, b, n=2000, seed=0):
    """Khoảng tin cậy 95% của macro-F1(b) - macro-F1(a) bằng bootstrap."""
    rng, d = np.random.default_rng(seed), []
    for _ in range(n):
        i = rng.integers(0, len(y), len(y))
        d.append(f1_score(y[i], b[i], average="macro") - f1_score(y[i], a[i], average="macro"))
    return [round(float(x), 4) for x in np.percentile(d, [2.5, 97.5])]


def oof_scores(train):
    """Xác suất tích cực out-of-fold của LR (5 fold, nhóm theo sản phẩm)."""
    X, y = train["content"].to_numpy(), train["is_positive"].to_numpy()
    p = np.zeros(len(train))
    for k, (tr, va) in enumerate(GroupKFold(5).split(X, y, train["product_id"])):
        p[va] = build("lr").fit(X[tr].tolist(), y[tr]).predict_proba(X[va].tolist())[:, 1]
        print(f"oof fold {k + 1}/5", flush=True)
    return p


def main():
    train = pd.read_parquet(f"{DATA}/train.parquet").reset_index(drop=True)
    test = pd.read_parquet(f"{DATA}/test.parquet")
    lab = pd.read_csv(f"{DATA}/eval/labeled.csv")
    lab = lab[lab["label"] != "none"]
    lab["human_pos"] = lab["label"] == "pos"
    sets = {"stars": (test["content"].tolist(), test["is_positive"].to_numpy())}
    for s in ("random", "hi_neg", "lo_pos"):
        part = lab[lab["set"] == s]
        sets["human" if s == "random" else s] = (part["content"].tolist(), part["human_pos"].to_numpy())
    rnd = lab[lab["set"] == "random"]
    out = {"stars_vs_human": metrics(rnd["human_pos"].to_numpy(), (rnd["rating"] >= 4).to_numpy())}

    p_oof = oof_scores(train)
    y = train["is_positive"].to_numpy()
    sus_pos = y & (p_oof <= LO)              # 4–5 sao nhưng nội dung chê
    sus_neg = ~y & (p_oof >= HI)             # 1–3 sao nhưng nội dung khen
    out["suspect"] = {"pos_to_neg": int(sus_pos.sum()), "neg_to_pos": int(sus_neg.sum()), "train": int(len(y))}
    print("nghi sai:", out["suspect"], flush=True)

    variants = {
        "base": (np.ones(len(y), bool), y),
        "drop": (~(sus_pos | sus_neg), y),
        "flip": (np.ones(len(y), bool), np.where(sus_pos | sus_neg, ~y, y)),
        "flip_pos": (np.ones(len(y), bool), np.where(sus_pos, False, y)),
    }
    os.makedirs(f"{MODEL_DIR}/try", exist_ok=True)
    preds, res = {}, {}
    X = train["content"].to_numpy()
    for name in ("nb", "svm", "lr"):
        for v, (keep, yy) in variants.items():
            t = time.time()
            pipe = build(name).fit(X[keep].tolist(), yy[keep])
            r = {"fit_s": round(time.time() - t, 1), "train_rows": int(keep.sum()),
                 "train_pos_rate": round(float(yy[keep].mean()), 4)}
            for s, (xs, ys) in sets.items():
                p = pipe.predict(xs).astype(bool)
                preds[(name, v, s)] = p
                r[s] = metrics(ys, p)
            if v != "base":
                ys = sets["human"][1]
                r["human_macro_f1_diff_ci95"] = boot_diff(ys, preds[(name, "base", "human")], preds[(name, v, "human")])
                joblib.dump(pipe, f"{MODEL_DIR}/try/{name}_{v}.joblib")
            res[f"{name}/{v}"] = r
            print(name, v, "stars F1", r["stars"]["macro_f1"], "human F1", r["human"]["macro_f1"],
                  "acc", r["human"]["accuracy"], "hi_neg acc", r["hi_neg"]["accuracy"],
                  "lo_pos acc", r["lo_pos"]["accuracy"], flush=True)
            out["results"] = res
            json.dump(out, open(f"{DATA}/eval/clean_results.json", "w"), indent=2)


if __name__ == "__main__":
    main()
