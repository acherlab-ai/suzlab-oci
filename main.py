import asyncio
import hashlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import oci
import psycopg
from fastapi import FastAPI, Header, HTTPException
from psycopg.rows import dict_row

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("suzlab-oci-provisioner")

REGION = os.getenv("OCI_REGION", "ap-tokyo-1").strip()
POLL_SECONDS = max(120, int(os.getenv("POLL_SECONDS", "300")))
AUTO_PROVISION = os.getenv("AUTO_PROVISION", "false").lower() == "true"
ALLOW_A1 = os.getenv("CONFIRM_A1_POTENTIAL_CHARGES", "false").lower() == "true"
MAX_ATTEMPTS = max(1, int(os.getenv("MAX_CREATE_ATTEMPTS_PER_VM", "3")))
STALE_MINUTES = max(10, int(os.getenv("STALE_JOB_MINUTES", "30")))
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "").strip()
SSH_KEY = os.getenv("SSH_PUBLIC_KEY", "").strip()

REQUIRED_ENV = [
    "OCI_USER_OCID", "OCI_TENANCY_OCID", "OCI_FINGERPRINT", "OCI_PRIVATE_KEY",
    "OCI_COMPARTMENT_OCID", "OCI_SUBNET_OCID", "OCI_IMAGE_ARM64_OCID",
    "OCI_IMAGE_AMD64_OCID", "DATABASE_URL", "ADMIN_TOKEN", "SSH_PUBLIC_KEY",
]
TELEGRAM_ENV = ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"]

TARGETS = {
    "a1": {
        "shape": "VM.Standard.A1.Flex", "ocpus": 4, "memory": 24,
        "disk": 100, "arch": "arm64", "name": "suzlab-a1-4-24",
    },
    "e2": {
        "shape": "VM.Standard.E2.1.Micro", "ocpus": None, "memory": None,
        "disk": 50, "arch": "amd64", "name": "suzlab-e2-micro",
    },
}

def env_missing():
    return [name for name in REQUIRED_ENV if not os.getenv(name, "").strip()]

def telegram_ready():
    return all(os.getenv(k, "").strip() for k in TELEGRAM_ENV)

def telegram_send(message):
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        log.warning("Telegram is not configured; notification not sent.")
        return False
    try:
        import urllib.request
        import urllib.parse
        body = urllib.parse.urlencode({
            "chat_id": chat_id,
            "text": message,
            "parse_mode": "HTML",
            "disable_web_page_preview": "true",
        }).encode()
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as response:
            result = json.loads(response.read().decode("utf-8"))
        if not result.get("ok"):
            log.error("Telegram API returned an unsuccessful response.")
            return False
        return True
    except Exception as exc:
        log.error("Telegram notification failed: %s", type(exc).__name__)
        return False

def notify(message):
    log.info("Notification: %s", message.replace("\n", " | "))
    telegram_send(message)

def db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is missing.")
    return psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=10)

def init_db():
    with db() as conn:
        conn.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
          vm_key TEXT PRIMARY KEY,
          state TEXT NOT NULL DEFAULT 'pending',
          instance_id TEXT,
          attempts INTEGER NOT NULL DEFAULT 0,
          last_error TEXT,
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """)
        conn.execute("""
        CREATE TABLE IF NOT EXISTS app_state (
          state_key TEXT PRIMARY KEY,
          state_value TEXT NOT NULL,
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """)
        conn.execute("""
        CREATE TABLE IF NOT EXISTS events (
          id BIGSERIAL PRIMARY KEY,
          event_type TEXT NOT NULL,
          vm_key TEXT,
          message TEXT NOT NULL,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """)
        for key in TARGETS:
            conn.execute(
                "INSERT INTO jobs(vm_key,state) VALUES(%s,'pending') "
                "ON CONFLICT(vm_key) DO NOTHING", (key,)
            )

def state_get(key):
    with db() as conn:
        row = conn.execute(
            "SELECT state_value FROM app_state WHERE state_key=%s", (key,)
        ).fetchone()
    return row["state_value"] if row else None

def state_set(key, value):
    with db() as conn:
        conn.execute("""
          INSERT INTO app_state(state_key,state_value) VALUES(%s,%s)
          ON CONFLICT(state_key) DO UPDATE
          SET state_value=EXCLUDED.state_value, updated_at=NOW()
        """, (key, str(value)))

def event(event_type, message, vm_key=None):
    with db() as conn:
        conn.execute(
            "INSERT INTO events(event_type,vm_key,message) VALUES(%s,%s,%s)",
            (event_type, vm_key, message[:4000]),
        )

def check_config_and_alert():
    missing = env_missing()
    # The alert can only be sent when both Telegram settings exist.
    fingerprint = hashlib.sha256(",".join(missing).encode()).hexdigest()
    if missing:
        if telegram_ready():
            try:
                init_db()
                previous = state_get("missing_env_fingerprint")
                if previous != fingerprint:
                    names = "\n".join(f"❌ <code>{x}</code>" for x in missing)
                    telegram_send(
                        "⚠️ <b>SUZLAB OCI PROVISIONER</b>\n\n"
                        "<b>Thiếu cấu hình Railway Variables:</b>\n"
                        f"{names}\n\n"
                        f"Tổng: <b>{len(missing)}</b>\n"
                        "Trạng thái: <b>WAITING FOR CONFIGURATION</b>"
                    )
                    state_set("missing_env_fingerprint", fingerprint)
            except Exception as exc:
                log.error("Cannot persist configuration alert state: %s", type(exc).__name__)
        else:
            log.warning("Missing required environment variables: %s", ", ".join(missing))
        return False
    try:
        init_db()
        previous = state_get("missing_env_fingerprint")
        if previous:
            telegram_send(
                "✅ <b>SUZLAB OCI PROVISIONER</b>\n\n"
                "Đã tìm thấy đầy đủ biến môi trường bắt buộc.\n"
                "Tiếp theo sẽ kiểm tra xác thực OCI và Database."
            )
            state_set("missing_env_fingerprint", "")
    except Exception as exc:
        log.error("Database/configuration check failed: %s", type(exc).__name__)
        return False
    return True

def required(name):
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing environment variable: {name}")
    return value

def get_oci_config():
    key = required("OCI_PRIVATE_KEY").replace("\\n", "\n")
    cfg = {
        "user": required("OCI_USER_OCID"),
        "tenancy": required("OCI_TENANCY_OCID"),
        "fingerprint": required("OCI_FINGERPRINT"),
        "region": REGION,
        "key_content": key,
    }
    passphrase = os.getenv("OCI_PRIVATE_KEY_PASSPHRASE", "")
    if passphrase:
        cfg["pass_phrase"] = passphrase
    oci.config.validate_config(cfg)
    return cfg

def oci_clients():
    cfg = get_oci_config()
    signer = oci.signer.Signer(
        tenancy=cfg["tenancy"], user=cfg["user"],
        fingerprint=cfg["fingerprint"], private_key_file_location=None,
        pass_phrase=cfg.get("pass_phrase"), private_key_content=cfg["key_content"],
    )
    return (
        oci.core.ComputeClient(config={"region": REGION}, signer=signer),
        oci.identity.IdentityClient(config={"region": REGION}, signer=signer),
    )

def get_job(key):
    with db() as conn:
        return conn.execute("SELECT * FROM jobs WHERE vm_key=%s", (key,)).fetchone()

def update_job(key, **fields):
    allowed = {"state", "instance_id", "attempts", "last_error"}
    fields = {k: v for k, v in fields.items() if k in allowed}
    if not fields:
        return
    assignments = [f"{k}=%s" for k in fields]
    assignments.append("updated_at=NOW()")
    with db() as conn:
        conn.execute(
            f"UPDATE jobs SET {', '.join(assignments)} WHERE vm_key=%s",
            (*fields.values(), key),
        )

def get_ad_and_fault_domains(identity):
    tenancy = required("OCI_TENANCY_OCID")
    ads = identity.list_availability_domains(tenancy).data
    requested = os.getenv("OCI_AD_NAME", "").strip()
    if requested:
        ads = [ad for ad in ads if ad.name == requested]
    if not ads:
        raise RuntimeError("No Availability Domain found. Check OCI_AD_NAME.")
    # Select first AD; each fault domain is scanned.
    ad = ads[0]
    fds = identity.list_fault_domains(
        compartment_id=required("OCI_COMPARTMENT_OCID"),
        availability_domain=ad.name,
    ).data
    return ad.name, [fd.name for fd in fds]

def capacity_ok(compute, ad, fd, target):
    shape_config = None
    if target["ocpus"] is not None:
        shape_config = oci.core.models.CapacityReportInstanceShapeConfig(
            ocpus=target["ocpus"], memory_in_gbs=target["memory"]
        )
    shape_item = oci.core.models.CreateCapacityReportShapeAvailabilityDetails(
        instance_shape=target["shape"],
        fault_domain=fd,
        instance_shape_config=shape_config,
    )
    details = oci.core.models.CreateComputeCapacityReportDetails(
        compartment_id=required("OCI_TENANCY_OCID"),
        availability_domain=ad,
        shape_availabilities=[shape_item],
    )
    response = compute.create_compute_capacity_report(details).data
    for row in response.shape_availabilities or []:
        raw = oci.util.to_dict(row)
        log.info("Capacity result for %s/%s: %s", target["name"], fd,
                 json.dumps(raw, default=str))
        status = str(raw.get("availability_status", "")).upper()
        if status in {"AVAILABLE", "AVAILABLE_NOW", "AVAILABLE_WITHIN_LIMITS"}:
            return True
    # Fail closed: unknown/ambiguous responses never trigger instance creation.
    return False

def find_existing_instance(compute, compartment, display_name):
    # Prevent duplicate launches after a worker crash or a lost API response.
    page = None
    while True:
        response = compute.list_instances(
            compartment_id=compartment, page=page, limit=100
        )
        for instance in response.data:
            if instance.display_name == display_name and instance.lifecycle_state not in (
                "TERMINATED", "TERMINATING"
            ):
                return instance.id
        page = response.headers.get("opc-next-page")
        if not page:
            return None

def launch_instance(compute, ad, fd, target):
    compartment = required("OCI_COMPARTMENT_OCID")
    subnet = required("OCI_SUBNET_OCID")
    image_id = required(
        "OCI_IMAGE_ARM64_OCID" if target["arch"] == "arm64"
        else "OCI_IMAGE_AMD64_OCID"
    )
    image = compute.get_image(image_id).data
    if getattr(image, "lifecycle_state", "") != "AVAILABLE":
        raise RuntimeError("Selected image is not AVAILABLE.")
    if not SSH_KEY.startswith(("ssh-ed25519 ", "ssh-rsa ", "ecdsa-sha2-")):
        raise RuntimeError("SSH_PUBLIC_KEY does not look like a supported public key.")
    shape_config = None
    if target["ocpus"] is not None:
        shape_config = oci.core.models.LaunchInstanceShapeConfigDetails(
            ocpus=target["ocpus"], memory_in_gbs=target["memory"]
        )
    details = oci.core.models.LaunchInstanceDetails(
        availability_domain=ad,
        compartment_id=compartment,
        display_name=target["name"],
        shape=target["shape"],
        shape_config=shape_config,
        fault_domain=fd,
        image_id=image_id,
        subnet_id=subnet,
        metadata={"ssh_authorized_keys": SSH_KEY},
        create_vnic_details=oci.core.models.CreateVnicDetails(
            subnet_id=subnet, assign_public_ip=True
        ),
        source_details=oci.core.models.InstanceSourceViaImageDetails(
            source_type="image",
            image_id=image_id,
            boot_volume_size_in_gbs=target["disk"],
        ),
    )
    result = compute.launch_instance(details)
    return result.data.id

def provision_one(key, compute, identity, ad, fds):
    target = TARGETS[key]
    # A PostgreSQL advisory lock serializes workers and API-triggered scans.
    with db() as conn:
        lock_id = 810000 + (1 if key == "a1" else 2)
        locked = conn.execute("SELECT pg_try_advisory_lock(%s) AS ok", (lock_id,)).fetchone()["ok"]
        if not locked:
            return
        try:
            job = conn.execute("SELECT * FROM jobs WHERE vm_key=%s FOR UPDATE", (key,)).fetchone()
            if job["state"] == "created":
                return
            if job["attempts"] >= MAX_ATTEMPTS:
                return
            if key == "a1" and not ALLOW_A1:
                log.warning("A1 blocked: CONFIRM_A1_POTENTIAL_CHARGES is false.")
                return
            # Recover stale 'creating' states by checking OCI before any new launch.
            existing = find_existing_instance(
                compute, required("OCI_COMPARTMENT_OCID"), target["name"]
            )
            if existing:
                conn.execute(
                    "UPDATE jobs SET state='created',instance_id=%s,last_error=NULL,updated_at=NOW() "
                    "WHERE vm_key=%s", (existing, key)
                )
                notify(f"♻️ <b>{target['name']}</b>\nInstance đã tồn tại trên OCI.\n<code>{existing}</code>")
                return
            conn.execute(
                "UPDATE jobs SET state='scanning',last_error=NULL,updated_at=NOW() WHERE vm_key=%s",
                (key,),
            )
            for fd in fds:
                if not capacity_ok(compute, ad, fd, target):
                    continue
                # Recheck before launch, while holding the per-VM advisory lock.
                existing = find_existing_instance(
                    compute, required("OCI_COMPARTMENT_OCID"), target["name"]
                )
                if existing:
                    conn.execute(
                        "UPDATE jobs SET state='created',instance_id=%s,updated_at=NOW() WHERE vm_key=%s",
                        (existing, key),
                    )
                    return
                attempt = job["attempts"] + 1
                conn.execute(
                    "UPDATE jobs SET state='creating',attempts=%s,updated_at=NOW() WHERE vm_key=%s",
                    (attempt, key),
                )
                # Commit state before external OCI call so a restart can reconcile it.
                conn.commit()
                try:
                    instance_id = launch_instance(compute, ad, fd, target)
                    conn.execute(
                        "UPDATE jobs SET state='created',instance_id=%s,last_error=NULL,updated_at=NOW() "
                        "WHERE vm_key=%s", (instance_id, key)
                    )
                    conn.execute(
                        "INSERT INTO events(event_type,vm_key,message) VALUES('created',%s,%s)",
                        (key, f"Launch submitted: {instance_id}"),
                    )
                    notify(
                        f"✅ <b>{target['name']}</b>\nYêu cầu tạo VM đã gửi OCI.\n"
                        f"Shape: <code>{target['shape']}</code>\n"
                        f"Boot: {target['disk']} GB\nInstance OCID:\n<code>{instance_id}</code>"
                    )
                    return
                except Exception as exc:
                    # Leave 'creating' for next-cycle reconciliation if the outcome is uncertain.
                    msg = f"{type(exc).__name__}: {str(exc)[:700]}"
                    conn.execute(
                        "UPDATE jobs SET state='pending',last_error=%s,updated_at=NOW() WHERE vm_key=%s",
                        (msg, key),
                    )
                    notify(f"⚠️ <b>{target['name']}</b>\nTạo VM thất bại:\n<code>{msg}</code>")
                    raise
            conn.execute(
                "UPDATE jobs SET state='pending',updated_at=NOW() WHERE vm_key=%s", (key,)
            )
        finally:
            try:
                conn.execute("SELECT pg_advisory_unlock(%s)", (lock_id,))
            except Exception:
                pass

async def worker():
    await asyncio.sleep(3)
    while True:
        try:
            if not check_config_and_alert():
                await asyncio.sleep(POLL_SECONDS)
                continue
            if AUTO_PROVISION:
                compute, identity = oci_clients()
                # This signed call validates credentials and permissions.
                identity.get_tenancy(required("OCI_TENANCY_OCID"))
                ad, fds = get_ad_and_fault_domains(identity)
                for key in ("a1", "e2"):
                    try:
                        await asyncio.to_thread(provision_one, key, compute, identity, ad, fds)
                    except Exception:
                        log.exception("Provisioning cycle failed for %s", key)
        except Exception as exc:
            log.exception("Worker cycle failed")
            if telegram_ready():
                notify(
                    "🚨 <b>SUZLAB OCI PROVISIONER</b>\n"
                    f"Worker error: <code>{type(exc).__name__}: {str(exc)[:500]}</code>"
                )
        await asyncio.sleep(POLL_SECONDS)

def require_admin(authorization):
    if not ADMIN_TOKEN or authorization != f"Bearer {ADMIN_TOKEN}":
        raise HTTPException(status_code=401, detail="Unauthorized")

@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(worker())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass

app = FastAPI(title="SUZLAB OCI Auto Provisioner", version="2.0.0", lifespan=lifespan)

@app.get("/")
def root():
    return {
        "service": "SUZLAB OCI Auto Provisioner",
        "version": "2.0.0",
        "region": REGION,
        "poll_seconds": POLL_SECONDS,
        "auto_provision": AUTO_PROVISION,
    }

@app.get("/health")
def health():
    return {"ok": True, "time": datetime.now(timezone.utc).isoformat()}

@app.get("/config")
def config_status(authorization: str = Header(default="")):
    require_admin(authorization)
    missing = env_missing()
    return {
        "configured": not missing,
        "missing_variables": missing,
        "telegram_configured": telegram_ready(),
        "auto_provision": AUTO_PROVISION,
        "a1_charge_guard_enabled": ALLOW_A1,
    }

@app.get("/status")
def status(authorization: str = Header(default="")):
    require_admin(authorization)
    try:
        init_db()
        with db() as conn:
            jobs = conn.execute("SELECT * FROM jobs ORDER BY vm_key").fetchall()
            events = conn.execute(
                "SELECT id,event_type,vm_key,message,created_at FROM events "
                "ORDER BY id DESC LIMIT 30"
            ).fetchall()
        return {"region": REGION, "jobs": jobs, "recent_events": events}
    except Exception as exc:
        raise HTTPException(503, f"Database unavailable: {type(exc).__name__}")

@app.post("/retry/{vm_key}")
def retry(vm_key: str, authorization: str = Header(default="")):
    require_admin(authorization)
    if vm_key not in TARGETS:
        raise HTTPException(404, "Unknown VM key")
    init_db()
    update_job(vm_key, state="pending", attempts=0, last_error=None)
    notify(f"🔁 Retry requested for <b>{TARGETS[vm_key]['name']}</b>.")
    return {"ok": True, "vm_key": vm_key, "state": "pending"}

@app.post("/check-config")
def check_config_endpoint(authorization: str = Header(default="")):
    require_admin(authorization)
    ready = check_config_and_alert()
    return {"configured": ready, "missing_variables": env_missing()}

@app.post("/notify-test")
def notify_test(authorization: str = Header(default="")):
    require_admin(authorization)
    ok = telegram_send("🧪 <b>SUZLAB OCI PROVISIONER</b>\nTelegram test successful.")
    if not ok:
        raise HTTPException(502, "Telegram notification failed")
    return {"ok": True}
