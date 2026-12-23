"""Làm sạch review trước TF-IDF, dựa theo clean_text của repo social-media-sentiment-analysis-
(Thinh020305): chuẩn hóa Unicode NFC, chữ thường, bỏ URL / số điện thoại, thay teencode theo
từ điển (src/sentiment/teencode.csv, 532 cặp, lấy từ repo đó), bỏ ký tự không phải chữ.

    clean(text)              đúng như bản gốc (bỏ cả emoji)
    clean_emoji(text)        như trên nhưng giữ emoji thành token riêng

Dùng trong pipeline sklearn qua FunctionTransformer, nên khi chạy trong streaming cũng tự làm sạch
y hệt lúc train.
"""
import csv
import os
import re
import unicodedata

_PATH = os.path.join(os.path.dirname(__file__), "teencode.csv")
_URL = re.compile(r"http\S+|www\.\S+")
_PHONE = re.compile(r"(\+84|0)\d{8,10}")
_EMOJI = "\U0001F300-\U0001FAFF\u2600-\u27BF"
_NOT_LETTER = re.compile(r"[^a-zA-ZÀ-ỹ\s]")
_NOT_LETTER_EMOJI = re.compile(rf"[^a-zA-ZÀ-ỹ\s{_EMOJI}]")
_EMOJI_SPLIT = re.compile(rf"([{_EMOJI}])")
_SPACES = re.compile(r"\s+")
# token_pattern cho TF-IDF sau clean_emoji: từ >= 2 ký tự như mặc định, cộng mỗi emoji là 1 token
TOKEN_PATTERN = rf"(?u)\b\w\w+\b|[{_EMOJI}]"


def _load():
    pairs = {}
    with open(_PATH, encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            k, v = row["teencode"].strip().lower(), row["normal"].strip().lower()
            if k and v and k not in pairs:                    # trùng thì lấy nghĩa đầu tiên
                pairs[k] = v
    keys = sorted(pairs, key=len, reverse=True)               # cụm dài thay trước
    return pairs, re.compile(r"(?<!\w)(" + "|".join(map(re.escape, keys)) + r")(?!\w)")


_MAP, _TEEN = _load()


def _base(text):
    text = unicodedata.normalize("NFC", text if isinstance(text, str) else "").lower()
    text = _PHONE.sub(" ", _URL.sub(" ", text))
    return _TEEN.sub(lambda m: f" {_MAP[m.group(1)]} ", text)


def clean(text):
    return _SPACES.sub(" ", _NOT_LETTER.sub(" ", _base(text))).strip()


def clean_emoji(text):
    text = _EMOJI_SPLIT.sub(r" \1 ", _NOT_LETTER_EMOJI.sub(" ", _base(text)))
    return _SPACES.sub(" ", text).strip()


def clean_list(texts):                    # cho FunctionTransformer (nhận list/Series)
    return [clean(t) for t in texts]


def clean_emoji_list(texts):
    return [clean_emoji(t) for t in texts]
