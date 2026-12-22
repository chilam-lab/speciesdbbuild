-- Separa especievalida del SNIB en especie (binomio), subgenero e infraespecie.
--
-- El SNIB entrega en especievalida el nombre completo del taxón válido, que
-- puede incluir subgénero e infraespecie:
--   'Lynx rufus baileyi'                    -> ('Lynx rufus', '', 'baileyi')
--   'Sciurus (Guerlinguetus) granatensis'   -> ('Sciurus granatensis', 'Guerlinguetus', '')
--   'Pinus (Pinus) leiophylla chihuahuana'  -> ('Pinus leiophylla', 'Pinus', 'chihuahuana')
--   'Citrus x limon'                        -> ('Citrus x limon', '', '')   (híbrido)
--   'x Cupressocyparis leylandii'           -> ('x Cupressocyparis leylandii', '', '')
--   'Lynx'                                  -> ('Lynx', '', '')             (solo género)
-- Antes se usaba especievalida tal cual como especie, así que cada subespecie
-- quedaba como una "especie" aparte de su especie (p. ej. Lynx rufus baileyi
-- separada de Lynx rufus). Ahora la especie es siempre el binomio y la
-- subespecie/variedad/forma queda como dato del registro.
CREATE OR REPLACE FUNCTION snib_split_nombre(
    ev text,
    OUT binomio text,
    OUT subgenero text,
    OUT infra text
)
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
    t text[];
    n int;
    i int;
    g text;
BEGIN
    binomio := ''; subgenero := ''; infra := '';
    IF ev IS NULL OR btrim(ev) = '' THEN
        RETURN;
    END IF;

    subgenero := COALESCE(btrim(substring(ev FROM '\(([^)]*)\)')), '');
    t := regexp_split_to_array(btrim(regexp_replace(ev, '\s*\([^)]*\)\s*', ' ', 'g')), '\s+');
    n := array_length(t, 1);

    -- género (incluye híbridos intergenéricos 'x Genero')
    IF t[1] IN ('x', '×') AND n >= 2 THEN
        g := t[1] || ' ' || t[2]; i := 3;
    ELSE
        g := t[1]; i := 2;
    END IF;

    IF i > n THEN
        binomio := g;
        RETURN;
    END IF;

    -- epíteto (incluye híbridos 'Genero x epiteto')
    IF t[i] IN ('x', '×') AND i < n THEN
        binomio := g || ' ' || t[i] || ' ' || t[i + 1]; i := i + 2;
    ELSE
        binomio := g || ' ' || t[i]; i := i + 1;
    END IF;

    IF i <= n THEN
        infra := array_to_string(t[i:n], ' ');
    END IF;
END
$$;
