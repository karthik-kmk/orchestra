import re

REFERENCE = re.compile(
    r"\$\{(?:workflow\.inputs|tasks\.([\w-]+)\.output)((?:\.[\w-]+)*)\}"
)
