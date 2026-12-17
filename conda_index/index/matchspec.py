"""CEP 48 MatchSpec strings for v3 records."""

import re

FIELDS = ("version", "build", "build_number", "extras", "flags", "when")
SPEC = re.compile(r"^([^ =<>!~[\]]+)(?:\[(.*)\])?(.*)$", re.DOTALL)
PAIR = re.compile(r"([a-z_]+)=(\[[^\]]*\]|\"[^\"]*\"|'[^']*'|[^,]+)")


def v3_record(record: dict) -> dict:
    record = dict(record)
    for key in ("depends", "constrains"):
        if isinstance(record.get(key), list):
            record[key] = [cep48_matchspec(spec) for spec in record[key]]
    extra = record.get("extra_depends")
    if isinstance(extra, dict):
        record["extra_depends"] = {
            group: [cep48_matchspec(spec) for spec in specs]
            for group, specs in extra.items()
        }
    return record


def cep48_matchspec(spec: str) -> str:
    match = SPEC.match(spec.strip())
    if match is None or not re.fullmatch(r"[A-Za-z0-9_.+-]+", match.group(1)):
        return spec
    name, body, rest = match.group(1), match.group(2), match.group(3).strip()
    fields = {}
    if body and "=" in body:
        for key, raw in PAIR.findall(body):
            if key not in FIELDS:
                continue
            raw = raw.strip()
            fields[key] = (
                [
                    item.strip().strip("'\"")
                    for item in raw[1:-1].split(",")
                    if item.strip()
                ]
                if raw.startswith("[")
                else raw.strip("'\"")
            )
    elif body:
        fields["extras"] = [item.strip() for item in body.split(",") if item.strip()]
    bits = rest.split()
    if len(bits) == 2 and not re.search(r"[<>=!~,]", bits[1]):
        fields.setdefault("version", bits[0])
        fields.setdefault("build", bits[1])
    elif rest:
        fields.setdefault("version", rest.replace(" ", ""))
    parts = []
    for key in FIELDS:
        value = fields.get(key)
        if not value:
            continue
        if key in ("extras", "flags"):
            parts.append(f"{key}=[{','.join(value)}]")
        else:
            parts.append(f'{key}="{value}"')
    return f"{name}[{','.join(parts)}]" if parts else name
