---
'@aws-cdk-blocks/bb-agent': minor
---

`Agent` takes a `skills` option for [Agent Skills](https://agentskills.io): folders with a `SKILL.md` file and the files it points to. Set `skills: { source: 'skills' }` to a skill folder or a folder of skill folders. The system prompt lists the skills, and the model loads one with the `skills` tool and reads its files with the `readSkillFile` tool. `skills.select` picks a turn's skills from its tool context. `cdk synth` checks the skills and ships them in the AgentCore code asset; locally they are read from the project on every turn. A skill that breaks a rule (name, size, symbolic link, path outside the project) fails synth with `AgentErrors.InvalidSkill`. Skill scripts can't be run yet. An agent without `skills` is unchanged.
