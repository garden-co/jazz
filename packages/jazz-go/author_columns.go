package jazz

// CreatedByAccount and UpdatedByAccount are the id of the account that
// created or last updated a row, to filter (Eq, Ne, In) and order by.
// An author is never null, so IsNull matches no row. The account is the
// person, whichever of their logins wrote the row.
func CreatedByAccount[R any]() Column[R, string] {
	return Column[R, string]{name: "$createdBy.account"}
}

func UpdatedByAccount[R any]() Column[R, string] {
	return Column[R, string]{name: "$updatedBy.account"}
}
