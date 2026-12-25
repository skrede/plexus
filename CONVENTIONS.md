# coding conventions

The goal is a codebase that is lean — small, readable, fast — with no loss of features, 
capability, or speed. These conventions are written for people; they apply to everyone, 
including the agents that write much of the code. This file is authoritative for code 
style. When something here conflicts with habit, this wins.

## No planning artifacts

Planning lives in the planning tools, never in the code. Never reference an ID, key, or label
produced by a planning or issue-tracking tool — phase numbers, milestone names, plan or task
numbers, requirement IDs, invariant labels (`INV-2`, `SER-01`, …), or any planning-tool or issue-tracker
artifact — anywhere in the codebase: identifiers, comments, documentation, examples, and commit
messages.

State the *thing itself*, not its planning label. A comment explaining a real invariant says it
in plain words ("the core holds no platform-specific code"); it never cites "INV-2". If a reader
would have to open a planning document to decode a comment, the comment is wrong. The same goes
for narrative scaffolding from how the code was built — "the slice", "the gate", "this milestone"
— which means nothing to a reader of the finished code. Cut it.

## Language and portability

- Idiomatic C++20. Use the language; do not reinvent what the standard library, asio, or
  boost already do well.
- The code must compile and run on macOS, Linux, and Windows. Keep platform-specific code
  inside clearly isolated backends, never in the core.
- Follow the conventions of modern C++ libraries (standard library, asio, boost). Existing
  project conventions take precedence. If you are unsure, or a popular idiom contradicts the
  project, ask rather than guess.

## File and function size

These limits and the comment rules apply to every code file — C++, CMake (`CMakeLists.txt`,
`*.cmake`, `*.cmake.in`), shell (`*.sh`), Python (`*.py`) and Lua (`*.lua`) — and Markdown is
exempt.

The limits, lines **including comments and blank lines** — the budget is the whole thing as
it sits on screen:

| Unit                 | Target         | Hard ceiling |
| -------------------- | -------------- | ------------ |
| Function             | 5–15 lines     | 25 lines     |
| Function in `tests/` | 5–25 lines     | 40 lines     |
| File                 | ~100 lines     | 200 lines    |
| C++ file in `tests/` | ~100–200 lines | 400 lines    |

The `tests/` tier is the only relaxed one, and it covers C++ only: a CMake, shell, Python or Lua
file under `tests/` keeps the 200-line ceiling, and `examples/`, `tools/` and `benchmarks/` keep
25 and 200. In `tests/`, 25 and 200 stay the target to aim for; 40 and 400 are the hard ceilings.

Readability is the goal, not SOLID or DRY orthodoxy. Group code that is read together. Split
where it genuinely separates responsibilities — never to chase a number.

Each scope does **one thing**, and the smaller that one thing is, the cleaner the code reads: a
library does one thing, a namespace groups the types and functions working toward one thing, a class
does one thing, a function does one thing. A unit that runs over its ceiling is usually the "one
thing" drawn too broad — decompose it, do not widen the budget. (The genuinely-cohesive whole that
splitting would *harm* is the registered exception below, not the default.)

Forbidden:

- **Salami-slicing** — carving a cohesive unit into fragments just to fit a limit.
- **One-function files** — a file that exists only to hold a single function.
- **Artificial purity** — a wrapper or layer that adds indirection without separating a real
  responsibility.

Keep public headers lean by moving internal helpers into a `detail/` directory and a
`detail::` namespace. Make `detail/` files and `detail::` types as needed — but a `detail/`
file is still a real file and obeys these same rules.

Enforcement: the size gate **fails the build** on any code file over its file ceiling, and the
function-size gate (clang-tidy's size and cognitive-complexity checks, a function counted as it sits
on screen) fails it on a function over its function ceiling or the cognitive-complexity limit in all
C++ the Linux host's compile database holds: `lib/`, `backends/`, `tools/`, `examples/`,
`benchmarks/` (in a build with benchmarks enabled) and `tests/`, whose functions it holds to 40
lines. A function a macro declares is counted as it sits on screen when its body is written at the
call site, and by the length of the macro's body when the macro holds it, and the gate holds such
bodies whether the macro is the project's or a dependency's. The C++ sources only the ESP-IDF
projects compile hold by review, and so do all CMake, shell, Python and Lua functions. A change is
not done until it is within budget or its overage is a registered exception.

### Out-of-class member bodies

A class's member bodies that live outside its class body go in exactly one `impl/<class>.h` beside
the class's header (`plexus/freertos/freertos_executor.h` has `plexus/freertos/impl/freertos_executor.h`),
included as the last line before the header's closing `#endif`: the layout asio and Boost.Beast use.
Never split them into one header per verb. The `impl/` header is held to the same 200-line ceiling
and carries its own guard, spelled from its path. Decompose a class into owners first and place only
what remains there; trivial accessors stay in the class body. When two classes' bodies each need the
other complete, each class's `impl/` header includes the other class's header, so either header may
be included first. A `.cpp` stays the home of bodies that are compiled once.

### Exceptions

A file or function may exceed its ceiling only when it is a single cohesive whole that
splitting would *harm* — scattering shared state across files, or forcing an artificial-purity
layer. An exception is a considered decision, not a fallback; prefer decomposition, and reach
for an exception only when decomposition would make the code worse.

Every exception is registered in **`EXCEPTIONS.md`** — the single, complete list of every
sanctioned over-limit unit, each with its justification. There is **no in-code marker** and no
suppression comment of any kind, `NOLINT` included: the justification is bookkeeping, and bookkeeping
never belongs in the code. The size gate sanctions exactly the files `EXCEPTIONS.md` lists and fails
on any unlisted overage, or on a stale row whose file has since dropped to its ceiling or under it.
The function-size gate sanctions exactly the functions its function table lists, by file and name, up
to each row's ceiling, and fails on any unlisted overage or on a stale row in the same way. There are
no silent exceptions.

## Comments

The codebase is written for people to read. A comment must say something the code itself
cannot. **The default is no comment** — clear names and signatures carry the meaning.

Write a comment only when it does one of:

- **(a)** cites a source — a paper, RFC, spec, URL, bug report, or standards clause;
- **(b)** names a non-obvious algorithm or technique so a reader can look it up;
- **(c)** explains a non-obvious design choice in one or two sentences — a bug workaround, a
  deliberate tradeoff, or a contract / ordering / side-effect / invariant that is real but not
  visible from the code.

Delete everything else. Never write:

- comments that restate a name, signature, type, or obvious control flow in more words;
- tables or lists that transcribe the lines of code beneath them;
- sign-posting or narration ("this section does X", "first we … then we …");
- bookkeeping or process markers — size-gate justifications, ledgers, "see the doc" pointers,
  anything whose audience is the maintainer's process rather than the code's reader. That lives in
  `EXCEPTIONS.md` or the planning tools, never in the source.

A comment that merely repeats the next line is noise: it steals screen space, competes with
the code, and rots out of sync. Cut it. Keep a multi-line comment tight — no blank `//`
separator lines padding it out.

A comment longer than a short tag goes on its **own line above** the code it explains, never
trailing. A long trailing comment crowds the statement and forces the formatter to wrap the code
beneath it into an ugly multi-line shape; the line above is where the eye looks first anyway. A
brief trailing tag on a data line — a unit, an enumerator's value — is fine where it reads as part
of that line.

Comments count toward the size budget. A file that is 30% comments is usually
30% over-commented, not a candidate for a bigger budget — trim first. Do not write a novel.

## Includes

Internal project includes (`#include "..."`) come first, third-party libraries second,
standard-library headers third. Order matters only when something must precede something else
for a real reason.

- The three major sections are separated by one blank line.
- Within a major section, group includes by folder, separated by one blank line. In the project
  section the file's **own subsystem comes first** (its own folder/module), then the remaining
  project folder groups. Only one blank line between any two groups.
- Within a folder group, sort by the include's **file-name length, shortest first**; file names
  of equal length sort alphabetically, comparing byte-wise, so an uppercase letter sorts before
  every lowercase one.
- A folder group is **one directory**: `plexus/io` and `plexus/io/detail` are two groups. A
  directory forms one group per block, and so does the standard-library section, whose headers
  have no directory.
- The own subsystem is the file's **own directory**: for a header, its path below `include/` (or
  `shm-include/`); for a source or a test, the directory of the header it is named after, or its
  own directory when it includes a file beside it. The remaining project groups may come in any
  order.
- A section is decided by what the include names, not by its quotes: a quoted include of a file
  the repository does not hold, and every angle include that is not a C++ standard-library header
  (operating-system headers, OpenSSL, asio and Catch2 among them), is third-party.
- A **block** is a run of include and blank lines, ended by any other line, and the order is
  checked within each block. An include that must precede another for a real reason stands in its
  own block, under a one-line comment saying why.
- The include-order gate checks every source root (lib, backends, tests, examples, tools and
  benchmarks) and fails the build on any violation.

## Naming

- A member holding a callback or hook (a `move_only_function`) takes a `_cb` suffix and groups with
  the other callbacks in the member list — the suffix marks it as an injected behavior, not state.
  A queue of posted work (a container of `move_only_function`s) is state the class owns and takes no
  suffix.
- A topic or procedure is identified by its fully-qualified name. Spell the key `fqn` everywhere:
  parameters, fields, enumerators. "topic" and "procedure" remain the nouns for the entities
  (`topics()`, `topic_role`, `topic_qos`, `topic_hash`).
- A node member that registers something with the node and returns the RAII handle owning that
  registration is named for the act: `advertise`, `subscribe`, `serve`, `log`, `record`. A function
  that only builds a value and registers nothing is `make_<type>` (`make_caller`, `make_node`,
  `make_shm_member`), as in the standard library and asio (`make_shared`, `make_strand`,
  `make_work_guard`). A static named constructor is `T::make` (`key_pattern::make`).
  `create`/`open`/`attach` stay only where they mirror an OS or shared-memory verb pair
  (`broadcast_ring::create`/`attach`, `create_own_event`).
- Every `send()` on a byte channel takes `std::span<const std::byte> bytes`.
- `_options` names an aggregate of tunables that a caller supplies to a public constructor, factory or verb
  (in-declaration defaults, designated-initialized). `_config` names a resolved configuration that the library derives
  internally and that callers never spell (`handshake_fsm_config`, built by `make_fsm_cfg`; `reassembler::config`).

## Construction

- Only a pure aggregate keeps in-declaration defaults. Every other class initializes its members in
  the **constructor's init list, never in-declaration** — one place, one source of truth, so two
  defaults can never drift apart. A member that wants a default on such a class gets it in the init
  list; a class without a constructor that is not a pure aggregate declares one to carry it.
- A **pure aggregate** — a struct with no user-declared constructor, no private or protected data
  members, no virtual functions and no virtual or non-public bases, typically an options struct —
  may carry its defaults **in-declaration**. That keeps it an aggregate, so a caller designated-
  initializes only the fields it overrides (`node_options{.liveliness = {...}}`) and every other
  field keeps its default. Adding a constructor to carry defaults would forfeit designated
  initialization; do not.
- **The constructor's init list is written in member-declaration order.** Members initialize in
  declaration order regardless of the init-list order, so the two must agree (no `-Wreorder`). This
  has a consequence for the member triangle below: a member consumed by another member's constructor
  must be **declared before** its consumer, and that initialization dependency **overrides the length
  triangle** — the triangle is the shape where dependencies leave it free, never at the cost of a
  correct construction order.

## Class layout

Order a class body so the data is visible before the operations on it:

```
class T
{
    // leading private nested helper types (if any)

public:
    constructor(s)
    public functions

private:
    members          // data first, right after private:
    private functions
};
```

A private nested helper type a class needs may lead the class body, before `public:`. The member
triangle (above) orders the members within the leading private data block, subject to the
initialization-order constraint in **Construction**.

## Types and attributes

- **Spell out return types.** Do not write `auto` as a function's return type — the named type is
  what a reader looks for first, and `auto` makes the code harder to read and understand. The only
  exception is a return type that is genuinely unspellable (a lambda / closure), where `auto` is
  unavoidable. `auto` for a *local variable* is fine where the initializer makes the type obvious.
- **No `[[nodiscard]]`. Ever.** Do not decorate declarations with attributes the compiler does not
  require — they are visual noise. Keep attributes to the few the language genuinely needs.

## Header guards and namespaces

- Use header guards, not `#pragma once`. Format: `HPP_GUARD_<NAMESPACE>_<FOLDER>_FILENAME_H`, spelled from the
  header's path: below its `include/` (or `shm-include/`) directory for a library or tool header
  (`plexus/io/peer_session.h` is `HPP_GUARD_PLEXUS_IO_PEER_SESSION_H`) and for an example header under such a
  directory, and from the repository root for every other test, example or benchmark header
  (`tests/integration/engine/foo.h` is `HPP_GUARD_TESTS_INTEGRATION_ENGINE_FOO_H`, `examples/mcu/esp-idf/main/foo.h`
  is `HPP_GUARD_EXAMPLES_MCU_ESP_IDF_MAIN_FOO_H`, `benchmarks/relay/foo.h` is `HPP_GUARD_BENCHMARKS_RELAY_FOO_H`).
  Every character that is not a letter or digit becomes `_`, and a `.h.example` template carries the guard its copy
  will. The header-guard gate checks every tracked library, tool, test, example and benchmark header and template,
  and fails the build on a violation or on two headers deriving one guard.
- Do not write a `// namespace X` comment after a closing namespace brace.
- Do not write a comment after `#endif` restating the guard macro.

## API design

- No raw pointers in public APIs. Pass by `const&` (or by value, `std::span`, or a smart
  pointer where that is the right ownership story).
- Distinguish three things and never conflate them: **required** (no default),
  **required-with-default** (the override is optional), and **`std::optional`** (absence is
  itself meaningful). Do not use `std::optional` as a stand-in for a default.
- Pre-release, there is no `[[deprecated]]`. Delete a superseded type outright — there are no
  external users to cushion.
- A transport backend lands with a **conformance adapter**, the type through which the conformance kit
  drives it. The adapter is appended to `in_tree_adapters` in `tests/conformance/conformance_adapters.h`
  and passes every scenario its `config` declares; a backend without one is not merged. The list is
  append-only, and the adapters every platform builds come before the POSIX-only ones.

## Lifetimes and ownership

- Structural, single-owner lifetimes. The owner sequences teardown.
- **Raw pointers are an anti-pattern — avoid them as far as possible.** Use a `unique_ptr` for sole
  ownership and a `shared_ptr` for genuinely shared ownership; for everything else, pass and store
  **references**. The system composes this way: an owner holds the long-lived utilities and hands
  them out by reference (a context object the parts reach through), so a non-owner never needs a
  pointer. A raw pointer survives only where absence is a real, modeled state (a nullable lookup
  result) — and even there prefer a reference or `std::optional` where it fits.
- A non-owning relationship that *must outlive* its holder is a **reference, not a raw pointer** — a
  reference says "not optional, not owned" without the nullability a pointer implies. Store it as
  `std::reference_wrapper<T>` when it lives in a container that needs assignability (a `std::vector`
  element, say). Reach for a smart pointer only when there is real shared or transferred ownership.
- No `std::shared_from_this` / `std::enable_shared_from_this`.
- No per-callback liveness guards that paper over a posted task outliving its target. If a
  posted closure can run after its target dies, fix the ownership and teardown sequencing —
  do not add a flag to guard every access.
- A destructor synchronously withdraws every entry point it installed in an object that outlives
  it — a registry or bus entry, a sink on a borrowed transport — so nothing reaches it through a
  freed `this`. It fires no callback and posts nothing that can reach it (a node's destroyed edge
  goes to observers owned elsewhere and captures none of the node), and it never runs the
  retiring half of `close()`. Posted work stays the owner's teardown sequencing: close, drain, then
  destroy, or destroy with the executor never run again.

## Formatting and tooling

- `.clang-format` is the formatter, and it is authoritative on its own for the mechanical rules:
  185-column lines, comments never reflowed to fit the column, short functions never auto-collapsed
  onto one line (the author decides), and includes left unsorted so the hand-ordering below holds.
  Run it.
- `.clang-tidy` is the linter. The function-size gate runs clang-tidy's size and complexity checks
  over all C++ in the host compile database, `tests/` held to 40 lines, with its own configuration,
  and fails the build.
- Apply both across the whole tree. A change is not done until both are clean — or its overage is a
  registered exception.

### Shape (readability guidelines, not rigid rules)

These shape the code for the human eye. They are judgment calls — a case that reads better the other
way is a fine exception. The intent is the rule; the shapes are how it usually looks. The point is to
make the next name easy to find.

- **Downward waterfall.** When a signature or declaration wraps, each continuation line is *longer
  than or equal to* the one above it, so the wrapped arguments slope downward and the eye falls to
  the next one.
- **Member triangle.** Order a class's members by overall declaration-line length, shortest first —
  the type name dictates the order — so the members form a downward slope. A **single space** precedes
  each name; names are *not* aligned into a column (only consecutive `=` assignments are aligned).
  Semantic grouping wins when it helps: keep the callbacks together even if a shorter line lands among
  them. The triangle yields to initialization order (see **Construction**); shape serves reading,
  never the reverse.
- **Logical blank lines.** A blank line inside a function separates logical parts — set-up from the
  work, one phase from the next — the way a paragraph break does. A member function with a body is
  separated from the member function before it and the one after it by a single blank line. A run of
  member declarations without bodies — plain declarations, pure virtuals, `using` lines, defaulted
  or deleted members — may stay packed, as the leading data members are.

## English

American spelling: "stabilizing", not "stabilising"; "color", not "colour".

## Commit messages

Format:

```
{Prefix}: {summary sentence}.

- {what was done, one line per item}
- {another item if applicable}
```

The summary line is brief and descriptive; the bullet list expands on it. A single-item commit
may omit the bullets. Allowed prefixes: **Feature, Fix, Refactor, Docs, Examples, Optimization,
Test, Build, WIP**. Use `WIP` when the commit does not compile.

The no-planning-artifacts rule applies to commit messages too: never reference a phase number,
plan or task ID, requirement or invariant label, or any other planning-tool artifact in a commit
message.
