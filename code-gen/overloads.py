import string
import argparse
import yaml

from pathlib import Path
from dataclasses import dataclass

ALPHABET = string.ascii_uppercase

TAB       = "%tab"
IDX       = "%idx"
TYPE      = "%type"
ALPHA     = "%alpha"
INNER     = "%inner"
FINALARGS = "%finalargs"

tab_cfg = {"tab" : "WRONG", "indent" : "WRONG"}


@dataclass
class _Function:
    name    : str
    typevar : str

@dataclass
class _OutArgs:
    type  : str
    inner : str


@dataclass
class _InArg:
    type : str
    inner: str
    fmt  : str
    join : str
    lines: list[str]


@dataclass
class Template:

    function : _Function
    outargs  : _OutArgs
    inargs   : list[_InArg]

    tab : str = "    "
    indent_lvl : int = 1


    @classmethod
    def from_yaml(cls, schema : dict):
        func   = _Function(**schema["function"])
        out    = _OutArgs(**schema["outargs"])
        inargs = [_InArg(**ia) for ia in schema["inargs"]]

        return cls(
            tab        = schema["tab"],
            indent_lvl = int(schema["indent_lvl"]) - 1,
            function   = func,
            outargs    = out,
            inargs     = inargs,
        )


def _resolve(
        fmtter: str, *,
        tab   : str = "",
        alpha : str = "",
        idx   : int = -1,
        type_ : str = "",
        inner : str = "",
        finalargs: str = ""
    ):
    
    return fmtter\
        .replace(TAB, tab or tab_cfg["tab"])\
        .replace(IDX, str(idx))\
        .replace(TYPE, type_)\
        .replace(ALPHA, alpha)\
        .replace(INNER, inner)\
        .replace(FINALARGS, finalargs)


def get_decl(name : str, inner : str):
    return f"{tab_cfg["indent"]}def {name}[{inner}]("


def get_rtype(type_ : str, inner : str):
    return f"{tab_cfg["indent"]}) -> {type_}[{inner}]: ..."


def get_arg_single(inargs : _InArg, alpha : str, idx : int): 
    inner = _resolve(inargs.inner, idx=idx, alpha=alpha)
    return _resolve(inargs.fmt, idx=idx, type_=inargs.type, inner=inner)


def finish_overload(
        decl : str, 
        args : str, 
        rtypes : str, 
        template : _InArg
    ):
    canvas = f"{tab_cfg["indent"]}@overload\n"
    canvas += decl + "\n"
    inner_args = "" 
    for line in template.lines:
        inner_args += f"{tab_cfg["indent"] + tab_cfg["tab"]}" + _resolve(line, finalargs=args) + "\n"

    canvas += inner_args
    canvas += rtypes

    return canvas


def get_letter(idx : int):
    return ALPHABET[idx]


def generate_one_overload(func : _Function, out : _OutArgs, arg : _InArg, n : int):
    """ n is number of typevars """

    if n > len(ALPHABET):
        raise ValueError

    data = {
        "inner_func" : [],
        "inner_out"  : [],
        "args"       : [],
    }

    for idx in range(n):
        alpha = get_letter(idx)
        idx += 1
        data["inner_func"].append(_resolve(func.typevar, alpha=alpha, idx=idx))
        data["inner_out"].append(_resolve(out.inner, alpha=alpha, idx=idx))
        data["args"].append(get_arg_single(arg, alpha, idx))
        

    inner_func = ", ".join(data["inner_func"])
    inner_out  = ", ".join(data["inner_out"])
    args_join  = _resolve(arg.join, tab=tab_cfg["tab"])
    args_str   = args_join.join(data["args"])

    dec_func = get_decl(func.name, inner_func)
    out_func = get_rtype(out.type, inner_out)

    return finish_overload(dec_func, args_str, out_func, arg)


def generate_all(template : Template, n : int):

    all_ovr = []
    
    for inarg in template.inargs:
        overloads = [
            generate_one_overload(template.function, template.outargs, inarg, idx+1) 
            for idx in range(n)
        ]
        all_ovr.append("\n\n".join(overloads))
    
    return "\n\n".join(all_ovr)


def parse_args():
    parser = argparse.ArgumentParser(description="Generate overloads from template file")
    parser.add_argument("path", help="Input file path", type=Path)
    parser.add_argument("-n", "--number", type=int, default=9, help="Number of overloads")
    parser.add_argument("-o", "--output", type=Path, default=None, help="Path to write to")
    parser.add_argument("-w", "--overwrite", action="store_true", help="Overwrite <-o> if exist")
    return parser.parse_args()



def main():

    args = parse_args()
    
    path   : Path = args.path
    number : int  = args.number

    with open(path, "r") as f:
        schema = yaml.safe_load(f)

    template = Template.from_yaml(schema)
    
    tab_cfg["tab"] = template.tab
    tab_cfg["indent"] = template.tab * template.indent_lvl

    canvas = generate_all(template, number)

    save_path : Path | None = args.output

    if save_path is None:
        print(canvas)
        return
    
    overwrite : bool = args.overwrite

    if not save_path.exists() or overwrite:
        with open(save_path, "w") as f:
            f.write(canvas)
        return
    
    print(canvas)
    raise FileExistsError(f"{str(save_path)} already exits, pass -w to overwrite")


if __name__ == "__main__":
    main()