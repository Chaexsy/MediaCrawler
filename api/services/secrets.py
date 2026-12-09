"""Encryption shared by the API and all workers through a runtime-injected key."""

import os
from cryptography.fernet import Fernet, InvalidToken


def cipher():
    key = os.environ.get("MEDIACRAWLER_SESSION_KEY")
    if not key:
        raise ValueError("请配置 MEDIACRAWLER_SESSION_KEY 后保存凭据")
    return Fernet(key.encode("ascii"))


def encrypt_secret(value):
    return cipher().encrypt(value.encode()).decode() if value else None


def decrypt_secret(value):
    if not value:
        return ""
    try:
        return cipher().decrypt(value.encode()).decode()
    except InvalidToken:
        raise ValueError("无法解密凭据，请检查运行时密钥") from None
