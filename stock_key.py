"""Manage only this project's Finnhub credential in the signed-in Windows account."""
import argparse
import getpass
import sys

from keyring.backends.Windows import WinVaultKeyring

SERVICE = "StockMarketLab/Finnhub"
ACCOUNT = "stock-lab"


def get_key():
    return WinVaultKeyring().get_password(SERVICE, ACCOUNT)


def setup():
    from fetch_quote import fetch_quote
    from quote import normalize_quote
    if not sys.stdin.isatty():
        raise RuntimeError("Interactive terminal required.")
    print("Enter the key once. It will be checked with AAPL and saved in Windows Credential Manager.")
    for _ in range(3):
        key = getpass.getpass("Finnhub API key (hidden): ").strip()
        if not key:
            return 1
        if not key.isascii() or not key.isprintable() or " " in key:
            print("Unexpected characters. Check the key.")
            continue
        try:
            normalize_quote("AAPL", fetch_quote("AAPL", key))
        except (ValueError, RuntimeError) as exc:
            print("Validation failed.", str(exc) if isinstance(exc, RuntimeError) else "Check the key.")
            continue
        WinVaultKeyring().set_password(SERVICE, ACCOUNT, key)
        if get_key() != key:
            raise RuntimeError("Credential check failed.")
        print("Finnhub verified and saved. You can close this window.")
        return 0
    return 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("setup", "status", "remove"))
    args = parser.parse_args()
    try:
        if args.action == "setup":
            return setup()
        if args.action == "remove" and get_key():
            WinVaultKeyring().delete_password(SERVICE, ACCOUNT)
        saved = bool(get_key())
        print("Finnhub credential:", "saved" if saved else "absent")
        return int(not saved and args.action == "status")
    except (KeyboardInterrupt, EOFError):
        print("Cancelled.")
        return 1
    except Exception:
        print("Could not access the Windows credential or validate the key.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
