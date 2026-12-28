# CHANGELOG

<!-- version list -->

## v4.2.0 (2026-12-28)

### Features

- An app gets the shared memory it asks for, and is refused what this engine does not grant
  ([`dcc5012`](https://github.com/arkitektio/plugin_engine/commit/dcc5012b338e3334013cdbdec8681034fb88a727))


## v4.1.0 (2026-12-28)

### Features

- Upgrade asks for the approval it is missing
  ([`f35f501`](https://github.com/arkitektio/plugin_engine/commit/f35f50185f514161b8694f76684a72aea60baeb8))


## v4.0.15 (2026-12-28)

### Bug Fixes

- Upgrading the engine or losing the hub no longer costs the apps it runs
  ([`e187be1`](https://github.com/arkitektio/plugin_engine/commit/e187be18d189183f05e87d49d143e0aa0322bcd9))

### Build System

- Require the kabinet client that declares an instance id
  ([`b6d6db7`](https://github.com/arkitektio/plugin_engine/commit/b6d6db7949c1eec65e3db5bbb71f00f12f336781))


## v4.0.14 (2026-12-18)

### Bug Fixes

- Runs on arkitekt 19
  ([`0d00dce`](https://github.com/arkitektio/plugin_engine/commit/0d00dce29d0aa622612f91e4d12a58a3b15b23bc))

- Runs on arkitekt 19.9, rekuest 19.7 and mikro 16.2
  ([`b0014c1`](https://github.com/arkitektio/plugin_engine/commit/b0014c11253d45d5b82fee096cfee698d80ed4c3))


## v4.0.13 (2026-11-24)

### Bug Fixes

- Build on arkitekt 18.5.2, rekuest 18, arkitekt-spec 13 and mikro 14.2
  ([`a446cf1`](https://github.com/arkitektio/plugin_engine/commit/a446cf1700db7bb4856278ef575d02edc39f88a5))


## v4.0.12 (2026-11-21)

### Bug Fixes

- Check the caller against the agent organization's identifier
  ([`f9d1f4d`](https://github.com/arkitektio/plugin_engine/commit/f9d1f4dafac888ad4057ce4336cc3f9070e000dd))


## v4.0.11 (2026-11-19)

### Bug Fixes

- **deps**: Arkitekt 18.2, rekuest 16.2, kabinet 9 and arkitekt-runtime 10.4
  ([`b4f0c27`](https://github.com/arkitektio/plugin_engine/commit/b4f0c27db1df75c24e9fa72e04b1d34f392ee4b9))


## v4.0.10 (2026-11-16)

### Bug Fixes

- Bloks are self-contained <Blok kind context> trees
  ([`1686049`](https://github.com/arkitektio/plugin_engine/commit/168604978b847a90e43624a8291bcd62f8f0db8b))

### Build System

- Lock arkitekt 18
  ([`a7e738f`](https://github.com/arkitektio/plugin_engine/commit/a7e738fe4158eda2219bb2b500ee02f4a4b72d55))


## v4.0.9 (2026-11-15)

### Bug Fixes

- **deps**: Arkitekt 17 and arkitekt-spec 11
  ([`06edfdc`](https://github.com/arkitektio/plugin_engine/commit/06edfdc2a94851fe11005b453f07d64db9578e25))


## v4.0.8 (2026-11-15)

### Bug Fixes

- **deps**: Rekuest 15.0.1 and arkitekt-runtime 10.0.1
  ([`ba664c1`](https://github.com/arkitektio/plugin_engine/commit/ba664c19b2838c0be52b3109e9332d9b0b4ea771))


## v4.0.7 (2026-11-15)

### Bug Fixes

- **deps**: Arkitekt 16, on agent protocol 2
  ([`bfc8a7e`](https://github.com/arkitektio/plugin_engine/commit/bfc8a7e35bedb341c327087d8de9715cd27204dd))


## v4.0.6 (2026-11-10)

### Bug Fixes

- **deps**: Arkitekt 14.1.0 and mikro 13, with the Open in Arkitekt badge
  ([`04a4567`](https://github.com/arkitektio/plugin_engine/commit/04a4567b23b7097997429600beda3c7cd6d30e89))


## v4.0.5 (2026-11-05)

### Bug Fixes

- Build on arkitekt 13.3, whose release also moves the 4-vanilla tag
  ([`9da80d0`](https://github.com/arkitektio/plugin_engine/commit/9da80d083b6c4721963c138d18bcba42932a36c7))


## v4.0.4 (2026-11-05)

### Bug Fixes

- The apps the engine starts run as the engine's device
  ([`a8ac1bc`](https://github.com/arkitektio/plugin_engine/commit/a8ac1bc9716e8886c11c95db356ab93c6ca55769))


## v4.0.3 (2026-11-03)

### Bug Fixes

- Build on arkitekt 13.1.0
  ([`a09e4a2`](https://github.com/arkitektio/plugin_engine/commit/a09e4a22f107cecd880fa327809b5c5a8a8b6f20))

### Refactoring

- Adopt Python 3.11 typing (X | None, builtin generics, collections.abc)
  ([`8b2dbce`](https://github.com/arkitektio/plugin_engine/commit/8b2dbce9ebc55cb95eea81747a0c1809a38b1375))


## v4.0.2 (2026-11-01)

### Bug Fixes

- Release an image built on arkitekt 13.0.0
  ([`39ba949`](https://github.com/arkitektio/plugin_engine/commit/39ba9497627c597f8a1a2c08e6cd65b4f17acb5d))

### Build System

- Lock arkitekt 13.0.0
  ([`03b7570`](https://github.com/arkitektio/plugin_engine/commit/03b7570ac312e0266ef84492e22b06ce2cd39702))


## v4.0.1 (2026-11-01)

### Bug Fixes

- Release an image built on arkitekt 12.1.0
  ([`7f5ba8b`](https://github.com/arkitektio/plugin_engine/commit/7f5ba8b104cf028d6ba1ad0ffd982c57a50240f9))

### Build System

- Lock arkitekt 12.1.0
  ([`cd19492`](https://github.com/arkitektio/plugin_engine/commit/cd19492535a71615466aceae30f2c42edf626c5d))


## v4.0.0 (2026-10-28)

### Build System

- Arkitekt 10, kabinet 6.1, rekuest 11.1, unlok 5.2
  ([`10e2f12`](https://github.com/arkitektio/plugin_engine/commit/10e2f12c64d890b5ef6455cc898eed2dfbe444c3))

### Features

- Ask for the scopes the engine's clients need, not read/write
  ([`f10c8c2`](https://github.com/arkitektio/plugin_engine/commit/f10c8c2b4d197dec21f9b9033b1d31e98dc13e1b))

### Breaking Changes

- Needs servers that declare their own scopes, and konstruktor releases that approve the engine with
  them.


## v3.0.0 (2026-10-28)

### Features

- On arkitekt 9 (blok v2, the organization-identifier servers)
  ([`2b3f0fe`](https://github.com/arkitektio/plugin_engine/commit/2b3f0feefefdd0e64dd426ae2d971bfe6b9ad13e))

### Breaking Changes

- Needs a hub with the servers of that wave (rekuest 11, mikro 12, ...).


## v2.3.1 (2026-10-23)

### Bug Fixes

- **deps**: Arkitekt 8, arkitekt-runtime 5.1
  ([`dbc63ae`](https://github.com/arkitektio/plugin_engine/commit/dbc63ae27f98fd98fa1795f651bda310adf0ac49))


## v2.3.0 (2026-10-20)

### Features

- An unapproved release is approved by whoever called the engine
  ([`1db178a`](https://github.com/arkitektio/plugin_engine/commit/1db178a0d464287de31ba3108d66e0d61692a156))


## v2.2.1 (2026-10-20)

### Bug Fixes

- The engine verifies a hub's signed challenges
  ([`693b56d`](https://github.com/arkitektio/plugin_engine/commit/693b56d74f7ecaeb8758f0c58c447bd7e34ff46d))


## v2.2.0 (2026-10-20)

### Features

- The engine marks its containers with the instance id it is attached as
  ([`b08ea13`](https://github.com/arkitektio/plugin_engine/commit/b08ea13090e968ecc7cf9eb11d2c598201990fc4))


## v2.1.0 (2026-10-20)

### Features

- The engine declares the container engine it needs, for an installer to grant
  ([`fc47095`](https://github.com/arkitektio/plugin_engine/commit/fc47095521d0db83597f90a6cc97265c040edba0))


## v2.0.0 (2026-10-16)

### Features

- Run apps on mandate keys, and act on them as agents
  ([`c225fdc`](https://github.com/arkitektio/plugin_engine/commit/c225fdc256deea2dcd9ae78ebcd3086d924d43fb))

### Breaking Changes

- The engine itself logs in with FAKTS_MANDATE_KEY (a key for plugin_engine issued by a member), not
  FAKTS_REDEEM_TOKEN. DEPLOYER_TOKEN_TTL_MINUTES is gone. Pods started under redeem tokens were
  signed out by lok's migration and need installing again.


## v1.1.0 (2026-10-15)

### Bug Fixes

- Build on arkitekt 6.7
  ([`d4ee917`](https://github.com/arkitektio/plugin_engine/commit/d4ee917eeda90fe7f06e6459f348ef7689b0cb19))

### Features

- The engine and its actions have logos
  ([`c0abacd`](https://github.com/arkitektio/plugin_engine/commit/c0abacd29ff634268134ec071ff74d46927ce2a0))


## v1.0.1 (2026-10-15)

### Bug Fixes

- An app the engine starts may log in over plain HTTP where the engine may
  ([`100f89d`](https://github.com/arkitektio/plugin_engine/commit/100f89d239b50dca7630fdd211d5795ac84c29bd))


## v1.0.0 (2026-10-14)

- Initial Release
