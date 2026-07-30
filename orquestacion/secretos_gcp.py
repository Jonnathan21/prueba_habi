"""
Cifrado/descifrado de la key de la service account de GCP.

El repo es público, así que la key de la service account nunca se versiona en
texto plano. Se versiona `gcp_key.enc.json` (ciphertext + salt + parámetros
KDF -- ninguno de esos campos es secreto por sí solo) y la contraseña se
comparte por fuera de GitHub. `Scrypt` como KDF es deliberado sobre PBKDF2:
al ser memory-hard, encarece mucho un ataque de fuerza bruta offline contra
el ciphertext público.

Uso (quien clona el repo, para probar la parte de BigQuery):
    export HABI_GCP_KEY_PASSPHRASE="<passphrase que te compartieron>"
    dagster dev -f orquestacion/dagster_defs.py    # descifra solo, al vuelo

Uso (generar el archivo cifrado, ya con una key de service account descargada):
    python orquestacion/secretos_gcp.py --cifrar /ruta/a/key-plana.json
"""
from __future__ import annotations
import base64
import json
import os
import tempfile
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives.kdf.scrypt import Scrypt

RUTA_CIFRADA = Path(__file__).resolve().parent / "gcp_key.enc.json"
VAR_PASSPHRASE = "HABI_GCP_KEY_PASSPHRASE"

# N alto a propósito (memory-hard): ~0.3-0.5s por intento en hardware normal.
# Suficiente para uso interactivo, caro para probar contraseñas en volumen.
_SCRYPT_N = 2**17
_SCRYPT_R = 8
_SCRYPT_P = 1


def _derivar_clave(passphrase: str, salt: bytes, n: int, r: int, p: int) -> bytes:
    kdf = Scrypt(salt=salt, length=32, n=n, r=r, p=p)
    return base64.urlsafe_b64encode(kdf.derive(passphrase.encode("utf-8")))


def cifrar(ruta_key_plana: Path, passphrase: str) -> Path:
    """Cifra una key de service account (JSON plano) y escribe RUTA_CIFRADA."""
    salt = os.urandom(16)
    clave = _derivar_clave(passphrase, salt, _SCRYPT_N, _SCRYPT_R, _SCRYPT_P)
    token = Fernet(clave).encrypt(ruta_key_plana.read_bytes())
    RUTA_CIFRADA.write_text(json.dumps({
        "salt": base64.b64encode(salt).decode(),
        "n": _SCRYPT_N, "r": _SCRYPT_R, "p": _SCRYPT_P,
        "ciphertext": token.decode(),
    }, indent=2))
    return RUTA_CIFRADA


def descifrar(passphrase: str) -> bytes:
    """Devuelve los bytes del JSON de la key ya descifrado."""
    datos = json.loads(RUTA_CIFRADA.read_text())
    salt = base64.b64decode(datos["salt"])
    clave = _derivar_clave(passphrase, salt, datos["n"], datos["r"], datos["p"])
    try:
        return Fernet(clave).decrypt(datos["ciphertext"].encode())
    except InvalidToken as exc:
        raise ValueError("Passphrase incorrecta (o gcp_key.enc.json corrupto).") from exc


def asegurar_credenciales_gcp() -> Path | None:
    """Deja GOOGLE_APPLICATION_CREDENTIALS listo para los clientes de GCP.

    Si ya está seteado (alguien usando su propia key), no hace nada.
    Si no, descifra gcp_key.enc.json con HABI_GCP_KEY_PASSPHRASE y apunta la
    variable a un archivo temporal (permisos 0600, propio del proceso).
    """
    if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        return None

    passphrase = os.environ.get(VAR_PASSPHRASE)
    if not passphrase:
        raise RuntimeError(
            f"Falta GOOGLE_APPLICATION_CREDENTIALS o {VAR_PASSPHRASE}. "
            "Ver README.md, seccion 'Probar contra BigQuery real'."
        )

    key_bytes = descifrar(passphrase)
    tmp = tempfile.NamedTemporaryFile(mode="wb", suffix=".json", delete=False)
    try:
        tmp.write(key_bytes)
    finally:
        tmp.close()
    os.chmod(tmp.name, 0o600)
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = tmp.name
    return Path(tmp.name)


def _main() -> None:
    import argparse
    import getpass

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cifrar", type=Path, metavar="KEY_JSON",
                         help="ruta a la key de service account en texto plano a cifrar")
    args = parser.parse_args()

    if not args.cifrar:
        parser.print_help()
        return

    passphrase = getpass.getpass("Passphrase para cifrar: ")
    if passphrase != getpass.getpass("Repite la passphrase: "):
        raise SystemExit("Las passphrases no coinciden.")
    if len(passphrase) < 12:
        raise SystemExit("Usa una passphrase de al menos 12 caracteres (el repo es público).")

    ruta = cifrar(args.cifrar, passphrase)
    print(f"Listo: {ruta}")


if __name__ == "__main__":
    _main()
