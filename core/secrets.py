"""
敏感凭据与环境变量加载模块 (Secrets & .env Management)
负责从本地/云端 .env 文件或系统/容器环境变量中读取与持久化账号密码、Webhook、Token 等敏感配置，
确保 config.json 中不包含任何明文密钥，可安全提交至公开仓库。
"""
import copy
import os
import logging
import threading
from pathlib import Path
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger("dollyteria.secrets")

# (config 嵌套路径, 对应的环境变量名)
SECRET_SPECS: List[Tuple[Tuple[str, ...], str]] = [
    (("auto_order", "username"), "DOLLYTERIA_USERNAME"),
    (("auto_order", "password"), "DOLLYTERIA_PASSWORD"),
    (("notifications", "discord", "webhook_url"), "DISCORD_WEBHOOK_URL"),
    (("notifications", "email", "smtp_user"), "SMTP_USER"),
    (("notifications", "email", "smtp_password"), "SMTP_PASSWORD"),
    (("notifications", "email", "receiver_email"), "SMTP_RECEIVER_EMAIL"),
    (("notifications", "line", "token"), "LINE_TOKEN"),
]

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_ENV_WRITE_LOCK = threading.Lock()


def _parse_dotenv_line(raw_line: str) -> Optional[Tuple[str, str]]:
    """解析单行 .env 配置，支持注释、export 前缀、单双引号包裹（保留空格）"""
    line = raw_line.strip()
    if not line or line.startswith("#"):
        return None
    if line.startswith("export "):
        line = line[7:].strip()
    if "=" not in line:
        return None
    key, value = line.split("=", 1)
    key = key.strip()
    if not key:
        return None
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        quote = value[0]
        value = value[1:-1]
        if quote == '"':
            value = value.replace('\\"', '"').replace("\\n", "\n")
    else:
        # 仅当未加引号且 # 前有空白时，视作行内注释
        hash_idx = value.find(" #")
        if hash_idx != -1:
            value = value[:hash_idx].rstrip()
    return key, value


def _format_dotenv_value(value: str) -> str:
    """将值安全格式化为 .env 行右侧内容（含空格/特殊字符时自动用双引号包裹并转义）"""
    val = str(value)
    if not val:
        return ""
    needs_quotes = any(ch in val for ch in (" ", "\t", "#", '"', "'", "\n", "\r"))
    if needs_quotes:
        escaped = val.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "")
        return f'"{escaped}"'
    return val


def load_dotenv_file(env_path: Path, override: bool = False) -> bool:
    """
    加载指定路径的 .env 文件到 os.environ。
    - override=False: 不覆盖已存在的非空环境变量
    - override=True: 仅用 .env 中的非空值覆盖 os.environ（适合持久化卷 DATA_DIR/.env 优先）
    """
    if not env_path or not env_path.is_file():
        return False
    loaded_count = 0
    try:
        with open(env_path, "r", encoding="utf-8-sig") as f:
            for raw_line in f:
                parsed = _parse_dotenv_line(raw_line)
                if not parsed:
                    continue
                key, value = parsed
                if override:
                    if value != "":
                        os.environ[key] = value
                        loaded_count += 1
                else:
                    if key not in os.environ or os.environ.get(key, "") == "":
                        os.environ[key] = value
                        loaded_count += 1
        if loaded_count > 0:
            logger.info(f"已从 {env_path} 加载 {loaded_count} 项环境变量")
        return True
    except Exception as e:
        logger.warning(f"读取环境变量文件 {env_path} 失败: {e}")
        return False


def get_writable_dotenv_path() -> Path:
    """
    获取当前运行环境对应的可写 .env 路径：
    - 云端/Docker 容器模式 (DATA_DIR 已设置，如 /app/data): 写入挂载持久化卷下的 DATA_DIR/.env，重启与重建不丢失
    - 本地开发模式: 写入项目根目录下的 .env（已被 .gitignore 忽略）
    """
    data_dir = os.environ.get("DATA_DIR", "").strip()
    if data_dir:
        target_dir = Path(data_dir)
        target_dir.mkdir(parents=True, exist_ok=True)
        return target_dir / ".env"
    return _PROJECT_ROOT / ".env"


def save_secrets_to_dotenv(updates: Dict[str, str], env_path: Optional[Path] = None) -> Optional[Path]:
    """
    将非空敏感字段持久化写入当前机器的 .env 文件（保留原有注释与其他变量），
    并立即同步更新当前进程的 os.environ。
    """
    clean_updates = {k.strip(): str(v).strip() for k, v in (updates or {}).items() if k and str(v).strip()}
    if not clean_updates:
        return None

    target_path = Path(env_path) if env_path else get_writable_dotenv_path()
    with _ENV_WRITE_LOCK:
        target_path.parent.mkdir(parents=True, exist_ok=True)
        existing_lines: List[str] = []
        if target_path.is_file():
            try:
                with open(target_path, "r", encoding="utf-8-sig") as f:
                    existing_lines = f.read().splitlines()
            except Exception as e:
                logger.warning(f"读取旧 .env 失败，将重新创建: {e}")

        remaining = dict(clean_updates)
        new_lines: List[str] = []
        for raw_line in existing_lines:
            parsed = _parse_dotenv_line(raw_line)
            if parsed and parsed[0] in remaining:
                key = parsed[0]
                new_lines.append(f"{key}={_format_dotenv_value(remaining.pop(key))}")
            else:
                new_lines.append(raw_line)

        if remaining:
            if new_lines and new_lines[-1].strip() != "":
                new_lines.append("")
            for key, val in remaining.items():
                new_lines.append(f"{key}={_format_dotenv_value(val)}")

        tmp_path = target_path.with_name(f"{target_path.name}.tmp.{os.getpid()}")
        with open(tmp_path, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(new_lines) + "\n")
        os.replace(tmp_path, target_path)

        # Linux/Docker 下自动收紧权限为仅属主可读写 (0600)
        if os.name != "nt":
            try:
                os.chmod(target_path, 0o600)
            except Exception:
                pass

        for key, val in clean_updates.items():
            os.environ[key] = val

    logger.info(f"已将 {len(clean_updates)} 项敏感配置持久化保存至 {target_path}")
    return target_path


def load_dotenv_files(extra_paths: Optional[List[str]] = None) -> List[Path]:
    """
    按优先级加载 .env 文件：
    1. 项目根目录 .env（不覆盖系统/容器已注入的环境变量）
    2. 显式传入的 extra_paths（不覆盖）
    3. DATA_DIR/.env（云端持久化卷中由 Web 界面保存的 .env，非空值优先覆盖）
    """
    loaded: List[Path] = []
    seen: set = set()

    def _try_load(path: Path, override: bool):
        try:
            resolved = path.resolve()
        except Exception:
            resolved = path
        if resolved in seen:
            return
        seen.add(resolved)
        if load_dotenv_file(resolved, override=override):
            loaded.append(resolved)

    _try_load(_PROJECT_ROOT / ".env", override=False)

    cwd_env = Path.cwd() / ".env"
    _try_load(cwd_env, override=False)

    if extra_paths:
        for p in extra_paths:
            if p:
                _try_load(Path(p), override=False)

    data_dir = os.environ.get("DATA_DIR", "").strip()
    if data_dir:
        _try_load(Path(data_dir) / ".env", override=True)

    return loaded


def _get_nested(cfg: Dict, path: Tuple[str, ...]) -> str:
    cur = cfg
    for key in path:
        if not isinstance(cur, dict):
            return ""
        cur = cur.get(key)
    return str(cur).strip() if cur is not None else ""


def _set_nested(cfg: Dict, path: Tuple[str, ...], value: str):
    cur = cfg
    for key in path[:-1]:
        if key not in cur or not isinstance(cur[key], dict):
            cur[key] = {}
        cur = cur[key]
    cur[path[-1]] = value


def get_env_secret(env_var: str) -> str:
    return os.environ.get(env_var, "").strip()


def get_env_secret_flags() -> Dict[str, bool]:
    """返回各敏感字段是否已由环境变量（含 .env）配置的布尔标记"""
    flags: Dict[str, bool] = {}
    for path, env_var in SECRET_SPECS:
        flags[".".join(path)] = bool(get_env_secret(env_var))
    flags["web_password"] = bool(get_env_secret("WEB_PASSWORD"))
    return flags


def persist_secrets_from_config(cfg: Dict, env_path: Optional[Path] = None) -> Dict[str, str]:
    """
    从前端提交的配置字典中提取所有非空的敏感字段，自动写入本机/云端的 .env 文件，
    并返回本次实际更新的 {ENV_KEY: value} 字典。留空的字段不会覆盖已有的 .env 值。
    """
    updates: Dict[str, str] = {}
    for path, env_var in SECRET_SPECS:
        val = _get_nested(cfg or {}, path)
        if val:
            updates[env_var] = val
    if updates:
        save_secrets_to_dotenv(updates, env_path=env_path)
    return updates


def apply_env_secrets(cfg: Dict) -> Dict:
    """
    返回一份运行时配置副本：若环境变量中设置了对应的敏感字段，则优先注入环境变量的值。
    用于初始化 NotifierManager、AutoOrderHook 等运行时组件，绝不直接写回磁盘。
    """
    effective = copy.deepcopy(cfg or {})
    effective.pop("_env_secrets", None)
    for path, env_var in SECRET_SPECS:
        env_val = get_env_secret(env_var)
        if env_val:
            _set_nested(effective, path, env_val)
    return effective


def strip_env_secrets_for_save(cfg: Dict) -> Dict:
    """
    返回适合持久化写入 config.json 的配置副本：
    1. 移除前端元数据 _env_secrets
    2. 强制将所有敏感字段置空，确保 config.json 永远不包含账号密码、Webhook 与 Token
    """
    clean = copy.deepcopy(cfg or {})
    clean.pop("_env_secrets", None)
    for path, _ in SECRET_SPECS:
        _set_nested(clean, path, "")
    return clean


def sanitize_config_for_api(cfg: Dict) -> Dict:
    """
    返回供 Web 前端 GET /api/config 使用的脱敏配置副本：
    - 所有敏感字段返回空字符串（不向浏览器暴露明文密钥）
    - 附带 _env_secrets 字段，供前端展示“已由环境变量配置”提示并允许直接点击测试按钮
    """
    sanitized = strip_env_secrets_for_save(cfg)
    sanitized["_env_secrets"] = get_env_secret_flags()
    return sanitized
