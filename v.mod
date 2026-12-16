Module {
	name: 'query'
	description: 'Explicit-lifetime V columnar storage and vectorized query library: 64-byte-aligned typed columns with Arrow C Data Interface zero-copy interop, validity bitmaps, selection compaction, dictionary encoding, Kleene 3-valued expressions, separated query optimizer, hash aggregation/join, controlled CRC32C spill, and flow streaming bridges'
	version: '0.3.0'
	license: 'MIT'
	author: 'Lukasz Radkiewicz'
	repo_url: 'https://github.com/radoxv/query'
	repo_branch: 'main'
	dependencies: [
		'https://github.com/radoxv/base',
		'https://github.com/radoxv/memory',
		'https://github.com/radoxv/kernels',
		'https://github.com/radoxv/collections',
		'https://github.com/radoxv/codec',
		'https://github.com/radoxv/flow',
	]
}
