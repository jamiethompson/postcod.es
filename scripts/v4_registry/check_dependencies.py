"""Check installed package dependency closure, including requested extras."""
from importlib.metadata import distribution
import json
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

pending=[('postcodes-pipeline',frozenset()),('pytest',frozenset()),('setuptools',frozenset()),('wheel',frozenset()),('installer',frozenset())]
seen=set()
while pending:
    name,extras=pending.pop()
    key=(canonicalize_name(name),extras)
    if key in seen: continue
    seen.add(key)
    installed=distribution(name)
    for raw in installed.requires or []:
        requirement=Requirement(raw)
        if requirement.marker and not any(requirement.marker.evaluate({'extra':extra}) for extra in ({''}|set(extras))):
            continue
        dependency=distribution(requirement.name)
        if not requirement.specifier.contains(dependency.version):
            raise RuntimeError('Installed dependency version does not satisfy metadata')
        pending.append((requirement.name,frozenset(requirement.extras)))
print(json.dumps({'schema':'v4.dependencies/1','status':'ok','requirements_checked':len(seen)}))
