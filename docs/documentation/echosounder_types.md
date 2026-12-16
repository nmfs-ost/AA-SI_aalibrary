# Echosounder Types

`aalibrary.echosounder_types` knows which files are active acoustic data, by how their names end, and which echosounder models write them ([issue #27](https://github.com/nmfs-ost/AA-SI_aalibrary/issues/27)).

| Type | File names end with | Written by |
|---|---|---|
| EX | `.raw`, `.idx`, `.bot` | Kongsberg/Simrad EK60, EK80, ES60, ES70, ES80 |
| EK500 | `-Data`, `-Info`, `-Ping`, `-Vlog` | Simrad EK500 |
| EK5 | `.ek5` | |
| DAT | `.dat` | |
| DIDSON | `.ddf` | Sound Metrics DIDSON |

Endings are compared without regard to case (`.RAW` is `.raw`), and only the file's name counts, not the folders above it.

## Is This File Data?

```python
from pathlib import Path
from aalibrary.echosounder_types import (
    active_acoustic_data_types,
    echosounder_type_of,
    is_active_acoustic_data_file,
)

is_active_acoustic_data_file("D20231017-T211129.raw")         # True
is_active_acoustic_data_file("D20231017-T211129.raw.evi")     # False (Echoview's index)
echosounder_type_of("L0012-D20010703-T102030-Data").name     # "EK500"
active_acoustic_data_types()["EX"]                            # [".raw", ".idx", ".bot"]

# Only the data files in a folder:
data = [f for f in Path(r"C:/data/DX2301/EK80").iterdir() if is_active_acoustic_data_file(f)]
```

`is_active_acoustic_data_file(f, v=True)` also prints what it decided.

## Which EK/ES Model Recorded A `.raw` File?

Several models write `.raw` files, so the name doesn't say which one it was. The file does, in its first datagram: an EK60-style file names the sounder (the EK60's software calls itself "ER60"), and an EK80-style file names the application that recorded it ("EK80", "ES80"). `detect_model` reads just that datagram:

```python
from aalibrary.echosounder_types import check_echosounder, detect_model

detect_model(r"C:/data/DX2301/EK80/D20231017-T211129.raw")    # "EK80"

check = check_echosounder(r"C:/data/DX2301/EK80/D20231017-T211129.raw", "EK60")
check.ok         # False
check.problems   # ["D20231017-T211129.raw says it was recorded by EK80, not EK60."]
```

The upload functions take the model as `echosounder=` (and file the data under it), so `check_echosounder` is a way to make sure that's right before uploading. `.idx` and `.bot` files are checked by name only, since they don't name the sounder.

`file_types_for("EK80")` gives the endings a model writes: `[".raw", ".idx", ".bot"]`.

## Adding A System

The list covers the systems in use now, and grows as FMCs add theirs. No change to aalibrary is needed.

**In Python**, for the session:

```python
from aalibrary.echosounder_types import register_echosounder_type

register_echosounder_type(
    "ZUNIBAL",
    [".xyz"],                 # how the files' names end ("xyz" also works)
    models=["ZSR"],           # the models that write them (optional)
    description="Zunibal echosounder buoys",
)
```

**In a file**, for everyone using that computer: write the types to a JSON file and point the `AALIBRARY_ECHOSOUNDER_TYPES` environment variable at it. They're added to the built-in ones whenever aalibrary first needs the list.

```json
{
  "ZUNIBAL": {"suffixes": [".xyz"], "models": ["ZSR"], "description": "Zunibal echosounder buoys"},
  "ARIS": [".aris"]
}
```

A built-in type is only replaced when asked (`replace=True`), and a type needs at least one ending (an empty one would match every file).

The endings shown for Zunibal and ARIS above are placeholders: use the real ones for your system.

## Reference

::: aalibrary.echosounder_types
    options:
      show_root_heading: false
      show_source: true
      heading_level: 3
      members:
        - active_acoustic_data_types
        - is_active_acoustic_data_file
        - echosounder_type_of
        - file_types_for
        - detect_model
        - check_echosounder
        - register_echosounder_type
        - load_echosounder_types
        - echosounder_types
        - EchosounderType
        - EchosounderCheck
