import Rim.Foundation.Countermodels

open Rim.Foundation
open Rim.Foundation.Countermodels

private def cells : List Cell :=
  [.fresh, .firstPending, .firstActive, .firstRetired, .secondPending, .secondActive, .secondRetired]

private def commandText : Command Bool Bool → String
  | .propose k e => s!"propose,{k.toNat},{e.toNat + 1}"
  | .confirm k e => s!"confirm,{k.toNat},{e.toNat + 1}"
  | .close k e => s!"close,{k.toNat},{e.toNat + 1}"

private def cellText : Cell → String
  | .fresh => "idle,0"
  | .firstPending => "pending,1"
  | .firstActive => "active,1"
  | .firstRetired => "idle,1"
  | .secondPending => "pending,2"
  | .secondActive => "active,2"
  | .secondRetired => "idle,2"

private def reach (k : Bool) : Cell → List (Command Bool Bool)
  | .fresh => []
  | .firstPending => [.propose k false]
  | .firstActive => [.propose k false, .confirm k false]
  | .firstRetired => [.propose k false, .close k false]
  | .secondPending => [.propose k false, .close k false, .propose k true]
  | .secondActive => [.propose k false, .close k false, .propose k true, .confirm k true]
  | .secondRetired => [.propose k false, .close k false, .propose k true, .close k true]

private def commandsFor (k e : Bool) : List (Command Bool Bool) :=
  [.propose k e, .confirm k e, .close k e]

def main : IO Unit := do
  let p := protocol .regular
  for left in cells do
    for right in cells do
      let trace := reach false left ++ reach true right
      let state := p.run empty trace
      if state false != left || state true != right then
        throw (IO.userError "invalid reference setup")
      for key in [false, true] do
        for episode in [false, true] do
          for command in commandsFor key episode do
            let result := p.step state command
            let next := result.getD state
            IO.println (String.intercalate "\t" [
              String.intercalate ";" (trace.map commandText),
              commandText command,
              if result.isSome then "ok" else "rejected",
              cellText (next false),
              cellText (next true)
            ])
