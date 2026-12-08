"""Model sentiment dùng chung cho benchmark và job streaming.

DL base (tải sẵn từ Hugging Face, không train):  phobert, phobert_int8, visobert, distilbert
ML cổ điển (TF-IDF, train bằng train_ml.py):      nb, lr, svm

Giao diện chung:  predict(texts) -> (is_positive: bool[], score: float[])
    score = xác suất (hoặc điểm quy về 0..1) tích cực, is_positive = score >= 0,5
"""
import os
import time

import numpy as np

THREADS = int(os.getenv("MODEL_THREADS", "1"))   # mỗi task Spark dùng 1 core
BATCH = int(os.getenv("MODEL_BATCH", "32"))
MAX_TOKENS = int(os.getenv("MODEL_MAX_TOKENS", "128"))

MODELS = {
    # tên: (repo Hugging Face, nhãn tích cực, cần tách từ trước)
    "phobert": ("wonrax/phobert-base-vietnamese-sentiment", {"POS"}, True),
    "phobert_int8": ("wonrax/phobert-base-vietnamese-sentiment", {"POS"}, True),
    "visobert": ("5CD-AI/Vietnamese-Sentiment-visobert", {"POS"}, False),
    "distilbert": ("tabularisai/multilingual-sentiment-analysis", {"Positive", "Very Positive"}, False),
}
ML = ("nb", "lr", "svm")
MODEL_DIR = os.getenv("MODEL_DIR", "/data/bench/models")


class SkModel:
    def __init__(self, name):
        import joblib
        self.pipe = joblib.load(os.path.join(MODEL_DIR, f"{name}.joblib"))

    def predict(self, texts):
        if hasattr(self.pipe, "predict_proba"):
            score = self.pipe.predict_proba(texts)[:, 1]
        else:                                     # LinearSVC: quy khoảng cách tới siêu phẳng về 0..1
            score = 1 / (1 + np.exp(-self.pipe.decision_function(texts)))
        return score >= 0.5, score.astype(np.float32)


def load_int8(name, repo):
    """Lượng tử hóa động (Linear fp32 -> int8) một lần rồi lưu file. Các worker sau nạp thẳng file
    nhỏ hơn, không phải nạp bản fp32 rồi lượng tử lại (tốn gấp đôi RAM lúc nạp)."""
    import torch
    from transformers import AutoModelForSequenceClassification
    path = os.path.join(MODEL_DIR, f"{name}.pt")
    if os.path.exists(path):
        return torch.load(path, weights_only=False).eval()
    model = AutoModelForSequenceClassification.from_pretrained(repo).eval()
    model = torch.ao.quantization.quantize_dynamic(model, {torch.nn.Linear}, dtype=torch.qint8)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    torch.save(model, path + ".tmp")
    os.replace(path + ".tmp", path)
    return model


class Model:
    def __init__(self, name):
        import torch
        from transformers import AutoModelForSequenceClassification, AutoTokenizer
        torch.set_num_threads(THREADS)
        repo, pos_labels, self.segment = MODELS[name]
        self.torch = torch
        self.tok = AutoTokenizer.from_pretrained(repo, use_fast=not self.segment)
        if name.endswith("_int8"):
            model = load_int8(name, repo)
        else:
            model = AutoModelForSequenceClassification.from_pretrained(repo).eval()
        self.model = model
        self.pos_idx = [i for i, lab in model.config.id2label.items() if lab in pos_labels]
        if self.segment:                          # PhoBERT yêu cầu đầu vào đã tách từ ("giao_hàng")
            from pyvi import ViTokenizer
            self.seg = ViTokenizer.tokenize

    def predict(self, texts):
        texts = [self.seg(t) for t in texts] if self.segment else list(texts)
        # xếp theo độ dài để mỗi lô ít phải pad, xong trả lại đúng thứ tự
        order = np.argsort([len(t) for t in texts])
        score = np.empty(len(texts), dtype=np.float32)
        with self.torch.inference_mode():
            for i in range(0, len(texts), BATCH):
                idx = order[i:i + BATCH]
                enc = self.tok([texts[j] for j in idx], padding=True, truncation=True,
                               max_length=MAX_TOKENS, return_tensors="pt")
                prob = self.model(**enc).logits.softmax(-1)
                score[idx] = prob[:, self.pos_idx].sum(-1).numpy()
        return score >= 0.5, score


_cache = {}


def get(name):
    """Load 1 lần mỗi tiến trình Python (mỗi Python worker của Spark giữ 1 bản)."""
    if name not in _cache:
        t = time.time()
        _cache[name] = SkModel(name) if name in ML else Model(name)
        _cache[name].load_s = time.time() - t
    return _cache[name]
