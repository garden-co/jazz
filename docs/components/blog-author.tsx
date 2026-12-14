/** Photos of blog authors: the team photos from the garden-co/homepage repo,
    scaled down, in public/blog/authors. */
const authorAvatars: Record<string, string> = {
  "Anselm Eickhoff": "/blog/authors/anselm-eickhoff.png",
  "Joe Innes": "/blog/authors/joe-innes.png",
  "Nico Rainhart": "/blog/authors/nico-rainhart.png",
};

/** An author's name, after a small round photo when we have one. */
export function BlogAuthor({ name }: { name: string }) {
  const avatar = authorAvatars[name];
  return (
    <span className="blog-author">
      {avatar ? (
        // eslint-disable-next-line @next/next/no-img-element
        <img src={avatar} alt="" width={20} height={20} className="blog-author-avatar" />
      ) : null}
      {name}
    </span>
  );
}
