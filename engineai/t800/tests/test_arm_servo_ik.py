"""Optional offline integration with 4paradigm/phanthymotus#544 on PYTHONPATH."""
import json
import math
from types import SimpleNamespace

import pytest

from test_arm_servo import Rig


@pytest.mark.parametrize("selected", [("arm_l",), ("arm_r",), ("arm_l", "arm_r")])
def test_ik_position_motion(monkeypatch, selected):
    pytest.importorskip("actucore", reason="add phanthymotus#544 to PYTHONPATH")
    from actucore.plugins.ik import runtime
    from actucore.plugins.ik.plugin import IKPlugin

    rig = Rig(dry=True)
    card = rig.plugin
    ik = IKPlugin({}, None)
    monkeypatch.setattr(runtime.time, "time", lambda: rig.now)
    card.start()
    desc = card.dispatch("info", {})["control_interface"]

    def fetch(topic):
        assert topic == card._urdf_pub.topic
        return card._urdf_pub.messages[-1].data

    monkeypatch.setattr(ik, "_fetch_urdf_from_topic", fetch)
    started = ik.dispatch("ik", dict(action="start", control_interface=desc))
    assert started["base_link"] == "LINK_WAIST_YAW"
    assert {k: v["tip_link"] for k, v in started["arms"].items()} == {
        "arm_l": "LINK_WRIST_END_L", "arm_r": "LINK_WRIST_END_R",
    }
    assert ik.next_command() is None
    assert card.dispatch("start", {"input_topic": started["topic"]})["state"] == "running"
    q = [0., .35, 0., -.7, 0., 0., -.35, 0., -.7, 0.]
    offsets = {"arm_l": 0, "arm_r": 5}

    def observe(values):
        rig.observe(values)
        skeleton = rig.state.dispatch("joints", {})
        ik._on_json_input(SimpleNamespace(data=json.dumps(skeleton)))

    observe(q)
    targets = {}
    for arm in selected:
        i = offsets[arm]
        goal = q[i:i+5]
        goal[0] += .04
        targets[arm] = {"pose": list(ik._solvers[arm].forward(goal)[:3])}
    args = {"arms": targets} if len(selected) == 2 else dict(arm=arm, **targets[arm])
    plan = ik.dispatch("ik", dict(action="move_to", **args))
    assert plan["ok"], plan
    assert plan["steps"] > 1
    for _ in range(plan["steps"]):
        observe(card._position or q)
        cmd = ik.next_command()
        assert cmd["dof"] == 10 and cmd["source"] == "actucore:ik"
        assert cmd["obs_stamp_ms"] == int(rig.now * 1000)
        card._sub.callback(SimpleNamespace(data=json.dumps(cmd)))
        assert card._last_input["verdict"] == "applied", card._last_input
        for _ in range(4):
            rig.step(1 / (4 * started["rate_hz"]))
    for arm, i in offsets.items():
        actual = card._position[i:i+5]
        if arm in selected:
            xyz = ik._solvers[arm].forward(actual)[:3]
            assert math.dist(xyz, targets[arm]["pose"]) < .001
        else:
            assert actual == q[i:i+5]
    assert card._robot is None
    assert not ik.dispatch("ik", dict(action="move_to", pose=[5., 5., 5.]))["ok"]
    ik.dispatch("ik", {"action": "stop"})
    card.stop()
