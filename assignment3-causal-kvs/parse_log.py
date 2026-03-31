import argparse
import itertools
import re
from dataclasses import dataclass
from typing import Literal

get_line = re.compile(
    r"^client (?P<client_id>\S+) \[(?P<op_id>\d+)\] -> (?P<server_id>[\w-]+): get '(?P<key>\w+)' \|> '(?P<value>\w+)'$"
)
get_404_line = re.compile(
    r"^client (?P<client_id>\S+) \[(?P<op_id>\d+)\] -> (?P<server_id>[\w-]+): get '(?P<key>\w+)' \|> \[http 404\]$"
)
get_408_line = re.compile(
    r"^client (?P<client_id>\S+) \[(?P<op_id>\d+)\] -> (?P<server_id>[\w-]+): get '(?P<key>\w+)' \|> \[http 408\]$"
)
put_line = re.compile(
    r"^client (?P<client_id>\S+) \[(?P<op_id>\d+)\] -> (?P<server_id>[\w-]+): put '(?P<key>\w+)' := '(?P<value>\w+)'$"
)



@dataclass
class Op:
    op: Literal["get", "put"]
    op_id: int
    client_id: str
    key: str
    value: str

    @property
    def name(self) -> str:
        return f"{self.op}_{self.op_id}_{self.client_id}_{self.key}_{self.value}"

    def __str__(self):
        match self.op:
            case "get":
                return f"get('{self.key}') ▷ '{self.value}'"
            case "put":
                return f"put('{self.key}', '{self.value}')"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("file", type=str, help="Path to the log file")
    args = parser.parse_args()

    ops: list[Op] = []
    pending_gets: dict[tuple[str, int, str], str] = {}  # (client_id, op_id, key) -> key
    
    for line in open(args.file, "r"):
        line = line.strip()
        if (match := get_line.match(line)) is not None:
            ops.append(
                Op(
                    op="get",
                    op_id=int(match.group("op_id")),
                    client_id=match.group("client_id").replace("-", "_"),
                    key=match.group("key"),
                    value=match.group("value"),
                )
            )
        elif (match := get_404_line.match(line)) is not None:
            ops.append(
                Op(
                    op="get",
                    op_id=int(match.group("op_id")),
                    client_id=match.group("client_id").replace("-", "_"),
                    key=match.group("key"),
                    value=f"{match.group('key')}_404",
                )
            )
        elif (match := get_408_line.match(line)) is not None:
            ops.append(
                Op(
                    op="get",
                    op_id=int(match.group("op_id")),
                    client_id=match.group("client_id").replace("-", "_"),
                    key=match.group("key"),
                    value=f"{match.group('key')}_408",
                )
            )
        elif (match := put_line.match(line)) is not None:
            ops.append(
                Op(
                    op="put",
                    op_id=int(match.group("op_id")),
                    client_id=match.group("client_id").replace("-", "_"),
                    key=match.group("key"),
                    value=match.group("value"),
                )
            )


    # Handle any remaining pending GETs as timeouts
    for (client_id, op_id, key) in pending_gets:
        ops.append(
            Op(
                op="get",
                op_id=op_id,
                client_id=client_id,
                key=key,
                value=f"{key}_timeout",
            )
        )

    # Check if we have any operations before accessing
    if not ops:
        print("digraph trace { }")
        return

    ops_by_client: dict[str, list[Op]] = {}
    for op in ops:
        ops_by_client.setdefault(op.client_id, []).append(op)
    ops_by_value = {op.value: op for op in ops if op.op == "put"}

    last_op = ops[-1]

    print("digraph trace {")

    for client_id, client_ops in ops_by_client.items():
        print(f"subgraph {client_id} {{")
        print("cluster=true;")
        print("color=black;")
        print(f'label="{client_id}";')
        print("node [shape=rect, color=black];")
        for op in client_ops:
            if op == last_op:
                print(f'{op.name} [label="{op}", color=red];')
            else:
                print(f'{op.name} [label="{op}"];')
        # Program order
        for op1, op2 in itertools.pairwise(client_ops):
            print(f"{op1.name} -> {op2.name} [color=black, weight=10];")
        print("}")

    # Gets-from
    for op in (op for op in ops if op.op == "get"):
        if op.value in ops_by_value:
            put_op = ops_by_value[op.value]
            print(f"{put_op.name} -> {op.name} [color=blue, weight=10];")

    print("}")


if __name__ == "__main__":
    main()