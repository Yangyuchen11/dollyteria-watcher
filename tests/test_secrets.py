"""
测试敏感凭据 (.env / 环境变量) 加载、Web 界面写入 .env、运行时注入、API 脱敏与防回写逻辑
"""
import os
from pathlib import Path

from core.secrets import (
    load_dotenv_file,
    load_dotenv_files,
    save_secrets_to_dotenv,
    persist_secrets_from_config,
    apply_env_secrets,
    strip_env_secrets_for_save,
    sanitize_config_for_api,
)


def test_load_dotenv_file_parses_quotes_and_respects_existing_env(tmp_path: Path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join([
            "# 注释行",
            "DOLLYTERIA_USERNAME=user@example.com",
            'SMTP_PASSWORD="abcd efgh ijkl mnop"',
            "export DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/123/abc # 行内注释",
            "ALREADY_SET=from_file",
        ]),
        encoding="utf-8",
    )

    monkeypatch.delenv("DOLLYTERIA_USERNAME", raising=False)
    monkeypatch.delenv("SMTP_PASSWORD", raising=False)
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    monkeypatch.setenv("ALREADY_SET", "from_os")

    assert load_dotenv_file(env_file) is True
    assert os.environ["DOLLYTERIA_USERNAME"] == "user@example.com"
    assert os.environ["SMTP_PASSWORD"] == "abcd efgh ijkl mnop"
    assert os.environ["DISCORD_WEBHOOK_URL"] == "https://discord.com/api/webhooks/123/abc"
    # override=False 时系统环境变量优先
    assert os.environ["ALREADY_SET"] == "from_os"


def test_persist_secrets_from_web_config_to_dotenv(tmp_path: Path, monkeypatch):
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.delenv("DOLLYTERIA_USERNAME", raising=False)
    monkeypatch.delenv("DOLLYTERIA_PASSWORD", raising=False)
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    monkeypatch.delenv("SMTP_PASSWORD", raising=False)

    # 1. 前端首次提交账号密码、Webhook 与含空格的 Gmail 应用密码
    submitted = {
        "auto_order": {
            "enabled": True,
            "username": "cloud_user@example.com",
            "password": "cloud_password_123",
        },
        "notifications": {
            "discord": {
                "enabled": True,
                "webhook_url": "https://discord.com/api/webhooks/999/secret",
            },
            "email": {
                "enabled": True,
                "smtp_password": "aaaa bbbb cccc dddd",
            },
        },
    }
    updates = persist_secrets_from_config(submitted)
    assert updates["DOLLYTERIA_USERNAME"] == "cloud_user@example.com"
    assert updates["DOLLYTERIA_PASSWORD"] == "cloud_password_123"
    assert updates["DISCORD_WEBHOOK_URL"] == "https://discord.com/api/webhooks/999/secret"
    assert updates["SMTP_PASSWORD"] == "aaaa bbbb cccc dddd"

    env_file = data_dir / ".env"
    assert env_file.is_file()
    content = env_file.read_text(encoding="utf-8")
    assert 'SMTP_PASSWORD="aaaa bbbb cccc dddd"' in content

    # 2. 再次提交时密码框留空、仅修改 Webhook，原密码应保留不被清空
    second_submit = {
        "auto_order": {
            "enabled": True,
            "username": "",
            "password": "",
        },
        "notifications": {
            "discord": {
                "enabled": True,
                "webhook_url": "https://discord.com/api/webhooks/999/new_secret",
            },
        },
    }
    updates2 = persist_secrets_from_config(second_submit)
    assert list(updates2.keys()) == ["DISCORD_WEBHOOK_URL"]
    assert os.environ["DOLLYTERIA_PASSWORD"] == "cloud_password_123"
    assert os.environ["DISCORD_WEBHOOK_URL"] == "https://discord.com/api/webhooks/999/new_secret"

    # 3. 模拟容器重启：即使旧的环境变量里是老值，DATA_DIR/.env 里的持久化值仍优先恢复
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.com/api/webhooks/old/stale")
    monkeypatch.delenv("SMTP_PASSWORD", raising=False)
    load_dotenv_files()
    assert os.environ["DISCORD_WEBHOOK_URL"] == "https://discord.com/api/webhooks/999/new_secret"
    assert os.environ["SMTP_PASSWORD"] == "aaaa bbbb cccc dddd"


def test_apply_strip_and_sanitize_secrets(monkeypatch):
    monkeypatch.setenv("DOLLYTERIA_USERNAME", "env_user@example.com")
    monkeypatch.setenv("DOLLYTERIA_PASSWORD", "env_secret_pwd")
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.com/api/webhooks/env/token")
    monkeypatch.delenv("LINE_TOKEN", raising=False)

    base_cfg = {
        "auto_order": {
            "enabled": True,
            "username": "",
            "password": "",
        },
        "notifications": {
            "discord": {
                "enabled": True,
                "webhook_url": "",
            },
            "line": {
                "enabled": False,
                "token": "",
            },
        },
        "_env_secrets": {"auto_order.password": True},
    }

    # 1. 运行时注入环境变量
    effective = apply_env_secrets(base_cfg)
    assert effective["auto_order"]["username"] == "env_user@example.com"
    assert effective["auto_order"]["password"] == "env_secret_pwd"
    assert effective["notifications"]["discord"]["webhook_url"] == "https://discord.com/api/webhooks/env/token"
    assert "_env_secrets" not in effective
    assert base_cfg["auto_order"]["password"] == ""

    # 2. 保存到 config.json 时强制清空所有敏感字段，绝不落盘
    dirty_to_save = {
        "auto_order": {
            "enabled": True,
            "username": "env_user@example.com",
            "password": "env_secret_pwd",
        },
        "notifications": {
            "discord": {
                "enabled": True,
                "webhook_url": "https://discord.com/api/webhooks/env/token",
            },
            "line": {
                "enabled": False,
                "token": "should_not_persist_to_config_json",
            },
        },
        "_env_secrets": {"auto_order.password": True},
    }
    saved = strip_env_secrets_for_save(dirty_to_save)
    assert saved["auto_order"]["username"] == ""
    assert saved["auto_order"]["password"] == ""
    assert saved["notifications"]["discord"]["webhook_url"] == ""
    assert saved["notifications"]["line"]["token"] == ""
    assert "_env_secrets" not in saved

    # 3. API 返回脱敏配置并附带 _env_secrets 标记
    api_cfg = sanitize_config_for_api(dirty_to_save)
    assert api_cfg["auto_order"]["username"] == ""
    assert api_cfg["auto_order"]["password"] == ""
    assert api_cfg["notifications"]["discord"]["webhook_url"] == ""
    assert api_cfg["_env_secrets"]["auto_order.username"] is True
    assert api_cfg["_env_secrets"]["auto_order.password"] is True
    assert api_cfg["_env_secrets"]["notifications.discord.webhook_url"] is True
    assert api_cfg["_env_secrets"]["notifications.line.token"] is False


def test_quick_buy_frontend_checks_env_secrets():
    root_dir = Path(__file__).resolve().parent.parent
    app_js = (root_dir / "web" / "static" / "app.js").read_text(encoding="utf-8")
    start = app_js.index("async function quickBuyItem(")
    end = app_js.index("const isDry = qbCfg.dry_run", start)
    snippet = app_js[start:end]
    assert "_env_secrets" in snippet
    assert "envSecrets['auto_order.username']" in snippet
    assert "envSecrets['auto_order.password']" in snippet
