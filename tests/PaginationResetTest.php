<?php

declare(strict_types=1);

namespace Zing\Flysystem\Tos\Tests;

use League\Flysystem\DirectoryAttributes;
use League\Flysystem\FileAttributes;
use Tos\Model\DeleteMultiObjectsInput;
use Tos\Model\ListedCommonPrefix;
use Tos\Model\ListedObject;
use Tos\Model\ListObjectsInput;
use Tos\Model\ListObjectsOutput;
use Tos\Model\ObjectTobeDeleted;
use Tos\TosClient;
use Zing\Flysystem\Tos\TosAdapter;

/**
 * Regression tests for issue #1: paginated listings must preserve every page.
 *
 * listDirObjects() calls processObjects() and processPrefixes() once per page.
 * These tests verify that objects and common prefixes are appended across
 * pages, including shallow listings, empty pages, and recursive directory
 * deletion.
 *
 * @internal
 */
final class PaginationResetTest extends TestCase
{
    /**
     * @var \Mockery\MockInterface&\Tos\TosClient
     */
    private $client;

    private TosAdapter $tosAdapter;

    protected function setUp(): void
    {
        parent::setUp();

        $this->client = \Mockery::mock(TosClient::class);
        $this->tosAdapter = new TosAdapter($this->client, 'test');
    }

    public function testListContentsReturnsObjectsFromEveryPage(): void
    {
        // Page 1 carries a next marker, so listDirObjects() must issue a
        // second request with marker='marker-1'.
        $this->expectListPage('', '', true, $this->page('marker-1', [$this->file('page1.txt')]));
        $this->expectListPage('marker-1', '', true, $this->page('', [$this->file('page2.txt')]));

        $paths = $this->paths($this->tosAdapter->listContents('', true));

        // Before the fix, page 2 replaced page 1 and only page2.txt survived.
        $this->assertSame(['page1.txt', 'page2.txt'], $paths['files']);
        $this->assertSame([], $paths['directories']);
    }

    public function testListContentsKeepsObjectsAndPrefixesAcrossShallowPages(): void
    {
        $this->expectListPage(
            '',
            'orders/',
            false,
            $this->page(
                'marker-1',
                [$this->file('orders/page1.txt')],
                [new ListedCommonPrefix('orders/2026-01/')]
            )
        );
        $this->expectListPage(
            'marker-1',
            'orders/',
            false,
            $this->page(
                'marker-2',
                [$this->file('orders/page2.txt')],
                [new ListedCommonPrefix('orders/2026-02/')]
            )
        );
        // The last page has no common prefixes. It must not clear the
        // prefixes collected from the preceding pages.
        $this->expectListPage(
            'marker-2',
            'orders/',
            false,
            $this->page('', [$this->file('orders/page3.txt')])
        );

        $paths = $this->paths($this->tosAdapter->listContents('orders', false));

        $this->assertSame(
            ['orders/page1.txt', 'orders/page2.txt', 'orders/page3.txt'],
            $paths['files']
        );
        $this->assertSame(
            ['orders/2026-01', 'orders/2026-02'],
            $paths['directories']
        );
    }

    public function testListContentsReturnsNothingForEmptyDirectory(): void
    {
        $this->expectListPage('', '', true, $this->page(''));

        $this->assertSame(
            [
                'files' => [],
                'directories' => [],
            ],
            $this->paths($this->tosAdapter->listContents('', true))
        );
    }

    public function testListContentsKeepsEarlierObjectsWhenFinalPageIsEmpty(): void
    {
        $this->expectListPage('', '', true, $this->page('marker-1', [$this->file('page1.txt')]));
        $this->expectListPage('marker-1', '', true, $this->page(''));

        $paths = $this->paths($this->tosAdapter->listContents('', true));

        $this->assertSame(['page1.txt'], $paths['files']);
        $this->assertSame([], $paths['directories']);
    }

    public function testDeleteDirectoryDeletesObjectsFromEveryPage(): void
    {
        $this->expectListPage(
            '',
            'dir/',
            true,
            $this->page('marker-1', [$this->file('dir/page1.txt'), $this->file('dir/page2.txt')])
        );
        $this->expectListPage('marker-1', 'dir/', true, $this->page('', [$this->file('dir/page3.txt')]));

        $deletedKeys = [];
        $this->client->shouldReceive('deleteMultiObjects')
            ->once()
            ->withArgs([\Mockery::on(static function (DeleteMultiObjectsInput $input) use (&$deletedKeys): bool {
                $deletedKeys = array_map(
                    static fn (ObjectTobeDeleted $object): string => $object->getKey(),
                    $input->getObjects()
                );

                return $input->getBucket() === 'test';
            }),
            ])
            ->andReturn(null);

        $this->tosAdapter->deleteDirectory('dir');

        $this->assertSame(
            ['dir/page1.txt', 'dir/page2.txt', 'dir/page3.txt'],
            $deletedKeys
        );
    }

    private function file(string $key): ListedObject
    {
        $owner = null;

        return new ListedObject($key, 1_622_443_952, md5($key), 5, $owner, 'STANDARD');
    }

    /**
     * @param list<\Tos\Model\ListedObject> $objects
     * @param list<\Tos\Model\ListedCommonPrefix> $prefixes
     */
    private function page(string $nextMarker, array $objects = [], array $prefixes = []): ListObjectsOutput
    {
        $page = \Mockery::mock(ListObjectsOutput::class);
        $page->shouldReceive('getNextMarker')->andReturn($nextMarker);
        $page->shouldReceive('isTruncated')->andReturn($nextMarker !== '');
        $page->shouldReceive('getContents')->andReturn($objects);
        $page->shouldReceive('getCommonPrefixes')->andReturn($prefixes);

        return $page;
    }

    private function expectListPage(string $marker, string $prefix, bool $recursive, ListObjectsOutput $page): void
    {
        $matches = static fn (ListObjectsInput $input): bool => $input->getBucket() === 'test'
                && $input->getPrefix() === $prefix
                && $input->getMaxKeys() === 1000
                && $input->getDelimiter() === ($recursive ? '' : '/')
                && $input->getMarker() === $marker;

        $this->client->shouldReceive('listObjects')
            ->once()
            ->withArgs([\Mockery::on($matches)])
            ->andReturn($page);
    }

    /**
     * @param iterable<\League\Flysystem\StorageAttributes> $items
     *
     * @return array{files: list<string>, directories: list<string>}
     */
    private function paths(iterable $items): array
    {
        $paths = [
            'files' => [],
            'directories' => [],
        ];
        foreach ($items as $item) {
            if ($item instanceof FileAttributes) {
                $paths['files'][] = $item->path();
            } elseif ($item instanceof DirectoryAttributes) {
                $paths['directories'][] = $item->path();
            }
        }

        return $paths;
    }
}
