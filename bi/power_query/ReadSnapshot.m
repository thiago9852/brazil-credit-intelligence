(BlobPath as text, Format as text, ExpectedBytes as number) as table =>
let
    Account = AzureStorage.Blobs(StorageAccountUrl),
    Container = Account{[Name=StorageContainerName]}[Data],
    Match = Table.SelectRows(Container, each [Name] = BlobPath),
    Content = if Table.RowCount(Match) = 1
        then Binary.Buffer(Match{0}[Content])
        else error "Blob ausente ou ambíguo",
    Checked = if Binary.Length(Content) = ExpectedBytes then Content else error "Tamanho divergente",
    Output = if Format = "parquet" then Parquet.Document(Checked)
        else if Format = "csv" then Table.PromoteHeaders(
            Csv.Document(Checked, [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
            [PromoteAllScalars=true])
        else error "Formato fora do contrato"
in
    Output
