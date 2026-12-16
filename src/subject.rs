//! NATS subjects. Only a whole token is a wildcard. ">" consumes at least one token.

mod decision;
pub fn valid(s:&str, literal:bool)->bool {
 let mut parts=s.split('.').peekable();
 while let Some(t)=parts.next(){
  if t.is_empty() || t.as_bytes().iter().any(|x| x.is_ascii_whitespace()||*x==0){return false}
  if t==">" && (literal||parts.peek().is_some()) || t=="*" && literal{return false}
 }
 true
}

pub fn matches(filter:&str, subject:&str)->bool{
 let mut ts=subject.split('.');
 for part in filter.split('.') {
   let token=ts.next();
   match decision::wildcard_step(token.is_some(), part==">", part=="*", token==Some(part)) {
    decision::ADVANCE => {},
    decision::ACCEPT_TAIL => return true,
    _ => return false,
   }
 }
 ts.next().is_none()
}

#[cfg(test)]
mod tests{
 use super::*;
 #[test]fn match_semantics(){
  for (f,s,b) in [("a.*","a.b",true),("a.*","a.b.c",false),("a.>","a",false),("a.>","a.b.c",true),("foo*","foo",false),("a.街","a.街",true),("a.*.b","a.街.b",true)]{assert_eq!(matches(f,s),b,"{f} {s}")}
 }
 #[test]fn syntax(){
  for s in ["", ".", "a.",".a","foo.>.baz","a..b","x\t"]{assert!(!valid(s,false),"{s}")}
  for s in ["a*",".x.>",">","*","a.>.x"]{assert_eq!(valid(s,true),s=="a*","{s}")}
 }
}

/// Every literal subject accepted by 'narrow' is also accepted by 'wide'.
pub fn subset(narrow:&str,wide:&str)->bool{
 let mut a=narrow.split('.');
 for b in wide.split('.'){
  let Some(v)=a.next()else{return false};
  if b==">"{return true}
  if v==">" || (b!="*" && b!=v){return false}
 }
 a.next().is_none()
}
/// Substitute wildcards as in ordinary NATS mappings. A terminal '>' is a
/// token sequence, whereas each '*' capture is a single token.
pub fn transform(source:&str,target:&str,subject:&str)->Option<String>{
 if !matches(source,subject){return None}
 let mut captures=Vec::new();let mut tokens=subject.split('.');let mut rest=None;
 for token in source.split('.') {
  if token==">"{rest=Some(tokens.collect::<Vec<_>>().join("."));break}
  let t=tokens.next()?;
  if token=="*"{captures.push(t)}
 }
 let mut wildcard=0;let mut out=Vec::new();
 for t in target.split('.'){
  let value=match t{
   ">"=>rest.as_deref()?,
   "*"=>{wildcard+=1;*captures.get(wildcard-1)?},
   _=>{
    if let Some(s)=t.strip_prefix('$').or_else(||t.strip_prefix("{{wildcard(").and_then(|e|e.strip_suffix(")}}"))){
     if let Ok(n)=s.parse::<usize>(){*captures.get(n.checked_sub(1)?)?}else{t}
    }else{t}
   }
  };out.push(value);
 }
 let out=out.join(".");valid(&out,true).then_some(out)
}
#[cfg(test)]mod more_tests{
 use super::*;
 #[test]fn subset_patterns(){
  for (a,b,ok) in [("a.*","a.>",true),("a.>","a.*",false),("a.b","a.*",true),(">","a.>",false),("a","a.>",false),("a.b.*","a.*.>",true)]{assert_eq!(subset(a,b),ok,"{a} {b}")}
 }
 #[test]fn mapping(){assert_eq!(transform("a.*.*.>","z.$2.$1.>","a.b.c.d.e").as_deref(),Some("z.c.b.d.e"))}
}
