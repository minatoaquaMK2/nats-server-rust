# SPDX-License-Identifier: Apache-2.0
"""Emit readable Lean certificates for each exact captured MIR step.

Optional maintenance helper. It does not certify the trace; Lean checks each
annotated state and transition against Captured.body_0 in the authored proof.
"""

def st(bb, pc, **locals):
    args = " ".join(f"({k} := {v})" for k,v in locals.items())
    return f"control d m u {bb} {pc}" + (f" {args}" if args else "")

def seg(rows, indent = "  "):
    labels = []
    for (current, next_), proof in rows:
        name = f"step{len(labels)}"
        print(f"{indent}have {name} : evalStep (bodyProg Captured.body_0) 0")
        print(f"{indent}    ({current}) = .step ({next_}) :=")
        print(f"{indent}  {proof}")
        labels.append(name)
    return labels

def nested(labs, begin, shape):
    for name in (labs if shape == "reach" else reversed(labs)):
        begin = f".next ({begin}) {name}" if shape == "reach" else f".next {name} ({begin})"
    return begin

sw = st(0,4,r4="bit (limitZero m)",r5="fresh")
print('''/-- Execute the common comparison against zero. -/
private theorem prefixTrace (d m : BitVec 64) (u : Bool) :
    Reach Captured.body_0 (control d m u 0 0)''')
print(f"      ({sw}) := by")
prefix=[st(0,0),st(0,1,r4="fresh"),st(0,2,r4="fresh",r5="fresh"),
        st(0,3,r4="fresh",r5="num m"),sw]
labs=seg(zip(zip(prefix,prefix[1:]),["rfl","rfl","step_u64Use m rfl rfl","rfl"]))
print(f"  exact {nested(labs,'.refl','reach')}\n")

for k in ("Zero","Positive"):
    out="bit (!u)" if k=="Zero" else "bit (below d m)"
    truth=k=="Zero"
    b=1 if truth else 2
    js=[sw,st(b,0,r4="fresh",r5="fresh"),st(b,1,r4="fresh"),
        st(b,2,r4="fresh",**({"r6":"fresh"} if truth else {"r7":"fresh"})),
        st(b,3,r4="fresh",**({"r6":"bit u"} if truth else {"r7":"num d"}))]
    if truth:
        js+=[st(1,4,out=out,r4="fresh",r6="fresh"),st(1,5,out=out,r4="fresh")]
        code=["by rw [h] <;> rfl","rfl","rfl","rfl","rfl","rfl","rfl","rfl"]
    else:
        js+=[st(2,4,r4="fresh",r7="num d",r8="fresh"),
             st(2,5,r4="fresh",r7="num d",r8="num m"),
             st(2,6,out=out,r4="fresh",r7="fresh",r8="fresh"),
             st(2,7,out=out,r4="fresh",r7="fresh"),
             st(2,8,out=out,r4="fresh")]
        code=["by rw [h] <;> rfl","rfl","rfl","step_u64Use d rfl rfl","rfl","step_u64Use m rfl rfl","rfl","rfl","rfl","rfl","rfl"]
    js+=[st(3,0,out=out,r4="fresh"),st(3,1,out=out)]
    assert len(js)==len(code)+1
    print(f'''private theorem traceIf{k} (d m : BitVec 64) (u : Bool)
    (h : limitZero m = {str(truth).lower()}) :
    Executes Captured.body_0 ({sw})
      (.bool (Spec.shouldKeep d m u)) := by
  rw [expectedIf{k} d m u h]''')
    labs=seg(zip(zip(js,js[1:]),code))
    print(f"  exact {nested(labs,'.ret rfl','exec')}\n")
