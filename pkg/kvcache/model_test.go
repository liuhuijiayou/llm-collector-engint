package kvcache

const testModelName = "model-a"

func testModelState(cache *Cache) *ModelCache {
	model, _ := cache.findModel(testModelName)
	return model
}
