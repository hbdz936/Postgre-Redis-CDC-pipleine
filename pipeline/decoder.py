class Decoder:
    def __init__(self):
        self.tables = {}  # table id -> (name, columns)

    def decode(self, payload):
        self.buf, self.pos = payload, 1
        kind = chr(payload[0])

        if kind == "B":
            self.lsn, self.seq = self._int(8), 0
        elif kind == "R":
            table_id = self._int(4)
            self._string()                 # schema
            name = self._string()
            self.pos += 1                  # replica identity
            columns = []
            for _ in range(self._int(2)):
                is_key = self._int(1) == 1
                columns.append((self._string(), is_key))
                self.pos += 8              # type information
            self.tables[table_id] = (name, columns)
        elif kind in ("I", "U", "D"):
            return self._change(kind)
        elif kind == "C":
            self.pos += 9                  # flags and commit LSN
            return {"op": "commit", "end_lsn": self._int(8)}
        return None

    def _change(self, kind):
        name, columns = self.tables[self._int(4)]
        marker = self._take(1)
        old = None
        if kind == "U" and marker in (b"K", b"O"):
            old = self._row(columns)
            self._take(1)
        row = self._row(columns)
        keys = [col for col, is_key in columns if is_key]
        event = {
            "op": {"I": "insert", "U": "update", "D": "delete"}[kind],
            "table": name,
            "key": {k: row[k] for k in keys},
            "data": None if kind == "D" else row,
            "version": f"{self.lsn:016X}{self.seq:06d}",
        }
        if old and any(old[k] != row[k] for k in keys):
            event["old_key"] = {k: old[k] for k in keys}
        self.seq += 1
        return event

    def _row(self, columns):
        row = {}
        for i in range(self._int(2)):
            kind = self._take(1)
            if kind == b"t":
                row[columns[i][0]] = self._take(self._int(4)).decode()
            elif kind == b"n":
                row[columns[i][0]] = None
            # b"u": unchanged large value, not sent, so leave it out
        return row

    def _take(self, n):
        chunk = self.buf[self.pos:self.pos + n]
        self.pos += n
        return chunk

    def _int(self, n):
        return int.from_bytes(self._take(n), "big")

    def _string(self):
        end = self.buf.index(b"\x00", self.pos)
        text = self.buf[self.pos:end].decode()
        self.pos = end + 1
        return text