CREATE FUNCTION gcd(a int, b int) RETURNS int LANGUAGE javascript AS $$
while (b != 0) {
    let t = b;
    b = a % b;
    a = t;
}
return a;
$$;
