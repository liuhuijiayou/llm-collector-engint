package kvrecover

const testModelName = "model-a"

func testModelResult(result LoadResult) ModelLoadResult {
	return result.Models[testModelName]
}
