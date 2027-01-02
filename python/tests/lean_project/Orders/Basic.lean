/-! Orders and what they add up to. theorem not_one : in a comment -/

namespace Orders

/-- The sum of an order. -/
def total (items : List Nat) : Nat := items.foldl (· + ·) 0

theorem total_nil : total [] = 0 := rfl

structure Order where
  id : Nat
  items : List Nat
deriving Repr

inductive State | opened | paid (n : Nat)

axiom trusted_rate : Nat → Nat

end Orders
