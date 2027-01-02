import Orders.Basic

open Orders in
@[simp] theorem Orders.refund_zero (o : Order)
    (h : o.items = []) :
    total o.items = 0 := by
  rw [h]; exact total_nil

namespace Orders.Refund

private def helper (n : Nat) : Nat := total [n]

/- "def fake" /- nested -/ -/
theorem helper_eq (n : Nat) : helper n = n := by
  sorry

theorem uses_helper : helper 3 = 3 := helper_eq 3

noncomputable def fee (n : Nat) := trusted_rate n + "theorem x : ".length

theorem fee_self (n : Nat) : fee n = trusted_rate n + 12 := rfl

instance : Inhabited State := ⟨.opened⟩

example : total [] = 0 := total_nil

end Orders.Refund
