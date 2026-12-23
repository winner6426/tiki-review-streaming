"""
Không cần Spark: python -m pytest tests/unit/test_textnorm.py
"""
from src.sentiment import textnorm


def test_teencode():
    assert textnorm.clean("Sp ok k bị lỗi") == "sản phẩm ok không bị lỗi"


def test_url_phone_removed():
    assert textnorm.clean("xem http://a.vn gọi 0912345678 nhé") == "xem gọi nhé"


def test_emoji_kept_as_token():
    assert textnorm.clean_emoji("tốt 😍") == "tốt 😍"
    assert textnorm.clean("tốt 😍") == "tốt"
