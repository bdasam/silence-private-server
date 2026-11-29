"""TCU reply text for MQTT: what the car answered to a command.

Every text frame the vehicle sends after login ($FIND,OK, $IPAD,<host>, TEST:...)
except its $ASTRA login/heartbeat. $STMS carries the SIM ICCID, MSISDN and VIN
at indices 7, 8 and 9 (docs/COMMANDS.md in the outer repo): blanked here so they
never leave this process.

Named-command text arguments ($MESG) are validated with TEXT_ARG_RE.
"""
import re

REPLY_MAX = 512
X_HEX_MAX = 8192     # whole protocol X report frames (hex), for the position decoder
STMS_PRIVATE = (7, 8, 9)
PRIVATE = "[private]"

# Dashboard message text: letters, digits, spaces and basic punctuation, 1-40
# characters. No '$' (starts a TCU command), no ',' (field separator), no CR/LF.
TEXT_ARG_RE = re.compile(r"^[A-Za-z0-9 .!?'()/:&+-]{1,40}$")


def valid_text_arg(text):
    return isinstance(text, str) and bool(TEXT_ARG_RE.match(text)) and text.strip() == text and text != ""


# SIM ICCIDs (89 + 16-18 digits) anywhere in a frame
ICCID_RE = re.compile(r"(?<!\d)89\d{16,18}(?!\d)")


def raw_text(data):
    """Printable text of one socket frame (bytes), private fields blanked, or None
    for a frame with no text (ACK bytes, binary Z frames)."""
    raw = bytes(data)
    if raw[:1] == b"X" and len(raw) >= 3:
        # Binary protocol X report (not decoded yet): length and hex, capped
        return (f"X[{len(raw)} bytes] " + raw.hex())[:X_HEX_MAX]
    if not raw or raw[:1] not in (b"$", b"T", b","):
        return None
    text = raw.decode(errors="replace").strip("\r\n\x00 ")
    if not text:
        return None
    if text.startswith("$STMS,"):
        fields = text.split(",")
        for i in STMS_PRIVATE:
            if i < len(fields):
                fields[i] = PRIVATE
        text = ",".join(fields)
    text = ICCID_RE.sub(PRIVATE, text)
    return text[:REPLY_MAX]


def reply_text(data):
    """Reply text for one vehicle frame (bytes), or None if it isn't a reply."""
    text = bytes(data).decode(errors="replace").strip("\r\n\x00 ")
    if not text or text.startswith("$ASTRA"):
        return None
    if text.startswith("$STMS,"):
        fields = text.split(",")
        for i in STMS_PRIVATE:
            if i < len(fields):
                fields[i] = PRIVATE
        text = ",".join(fields)
    return text[:REPLY_MAX]
